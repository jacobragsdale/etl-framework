"""Daily positions: each account's net quantity and gross notional in each security, per trade date, from the day's
trades, and each account's latest activity. A run is for an interval of trade dates; rerunning one replaces its
positions and leaves every other day's alone.

This file is the job: its params, what it reads, what it writes and how, and the transform between them. The
transform and the check are pure: they see Arrow-backed pandas frames, never a database, so a run replays from its
snapshot."""

from datetime import date, time

import etl_framework as etl

from etl_framework.example.rows import Account, AccountActivity, DailyPosition, Trade

Meta = etl.Meta(
    owner=etl.Owner(team="Fixed Income Quant", primary="jacob", backup="zach", slack="#fi-etl-alerts", email=("fi-quant@example.com",)),
    tier="standard",
    sla=etl.Sla(deadline=time(7, 30), timezone="America/New_York"),
    runbook=etl.Runbook(
        impact="Morning portfolio optimizers and reporting jobs lack updated daily positions.",
        upstream="Depends on overnight trades and accounts extracts in the source database.",
        steps=("Inspect run.json in the snapshot folder for failing checks or NotReady inputs.", "Replay the run locally with `etl replay prices RUN_ID` to reproduce without touching production."),
    ),
    consumes=("etl://source/dbo.trades", "etl://source/dbo.accounts"),
    schedule="0 6 * * 1-5",
)


class Params(etl.Params):
    include_closed_accounts: bool = False
    """Whether trades in closed accounts count."""


class Inputs(etl.Inputs):
    trades = etl.Query(Trade, database="source", sql="sql/trades.sql", empty="allow")
    accounts = etl.Query(Account, database="source", sql="sql/accounts.sql", empty="fail")


class Outputs(etl.Outputs):
    positions = etl.Table(DailyPosition, database="warehouse", table="daily_positions", key=("trade_date", "account_id", "security_id"), write=etl.ReplaceWhere(interval="trade_date"))
    activity = etl.Table(AccountActivity, database="warehouse", table="account_activity", key=("account_id",), write=etl.Upsert())


def transform(inputs: Inputs, params: Params) -> Outputs:
    trades = inputs.trades.merge(inputs.accounts[["account_id", "closed"]], on="account_id", how="inner", validate="many_to_one")
    if not params.include_closed_accounts:
        trades = trades.loc[~trades["closed"]].copy()
    if not len(trades):
        return Outputs(positions=DailyPosition.empty(), activity=AccountActivity.empty())
    trades = trades.assign(signed_qty=trades["quantity"].where(trades["side"] == "BUY", -trades["quantity"]), notional=trades["quantity"] * trades["price"])
    positions = trades.groupby(["trade_date", "account_id", "security_id"], as_index=False, sort=True).agg(
        net_quantity=("signed_qty", "sum"), gross_notional=("notional", "sum"), trades=("trade_id", "size")
    )
    positions["gross_notional"] = positions["gross_notional"].round(2)
    activity = trades.groupby("account_id", as_index=False, sort=True).agg(last_trade_date=("trade_date", "max"), last_booked_at=("booked_at", "max"))
    return Outputs(positions=positions.reset_index(drop=True), activity=activity.reset_index(drop=True))


def check(inputs: Inputs, outputs: Outputs, params: Params) -> list[str]:
    """Reasons not to write, beyond the framework's own checks."""
    reasons: list[str] = []
    known = set(inputs.accounts["account_id"].tolist())
    if unknown := int((~inputs.trades["account_id"].isin(known)).sum()):
        reasons.append(f"{unknown} trades are in accounts the accounts table does not list")
    if (sides := set(inputs.trades["side"].dropna().unique().tolist())) - {"BUY", "SELL"}:
        reasons.append(f"trades have sides other than BUY and SELL: {sorted(sides - {'BUY', 'SELL'})}")
    if inputs.interval is not None and len(outputs.positions):
        end_day = inputs.interval.end.date()
        if late := sum(1 for day in outputs.positions["trade_date"].tolist() if isinstance(day, date) and day >= end_day):
            reasons.append(f"{late} positions are for trade dates after {date.isoformat(end_day)}")
    return reasons
