"""Finding a job and reading its contract. A job is a module, its `job.py`, that exports:

| Name | Required | What |
|---|---|---|
| `Meta` | yes | `jf.Meta(owner=..., runbook=...)`: who owns it, how urgent it is, when it runs |
| `Inputs` | yes | a subclass of `jf.Inputs` |
| `Outputs` | yes | a subclass of `jf.Outputs` |
| `transform` | yes | `transform(inputs) -> Outputs`, or `transform(inputs, params)` with `Params` |
| `Params` | no | a subclass of `jf.Params`, for a job with parameters |
| `check` | no | `check(inputs, outputs) -> list[str]`, or `check(inputs, outputs, params)`: its own reasons not to write |

A repo lists each job as an entry point in the `job_framework.jobs` group, whose name is the job's name in snapshots,
logs and the ledger; a module that is not listed is named by its module path."""

import importlib
import inspect
from collections.abc import Callable
from dataclasses import dataclass
from importlib.metadata import entry_points
from pathlib import Path
from types import ModuleType

from fi_core.errors import ContractError
from fi_core.meta import Meta

from job_framework.inputs import Inputs
from job_framework.outputs import Outputs
from job_framework.params import Params

GROUP = "job_framework.jobs"


class JobError(ContractError):
    """A job module that does not export the contract."""


@dataclass(frozen=True)
class Job:
    name: str
    module: str
    meta: Meta
    params: type[Params] | None
    inputs: type[Inputs]
    outputs: type[Outputs]
    transform: Callable[..., object]
    check: Callable[..., object] | None
    directory: Path
    """The folder of the job's module, which its params, SQL and fixture paths are relative to."""

    def default_params(self) -> Params | None:
        """`params/default.json` where the job has one, else the class's defaults; None for a job without params."""
        if self.params is None:
            return None
        file = self.directory / "params" / "default.json"
        return self.params.model_validate_json(file.read_text(encoding="utf-8")) if file.exists() else self.params()

    def run_transform(self, inputs: Inputs, params: Params | None) -> Outputs:
        outputs = self.transform(inputs, params) if _takes(self.transform, 2) else self.transform(inputs)
        if not isinstance(outputs, self.outputs):
            msg = f"{self.name}'s transform returned a {type(outputs).__name__}, not its Outputs: return Outputs(name=frame, ...)"
            raise JobError(msg)
        return outputs

    def run_check(self, inputs: Inputs, outputs: Outputs, params: Params | None) -> list[str]:
        if self.check is None:
            return []
        reasons = self.check(inputs, outputs, params) if _takes(self.check, 3) else self.check(inputs, outputs)
        if not isinstance(reasons, list) or not all(isinstance(reason, str) for reason in reasons):
            msg = f"{self.name}'s check returned a {type(reasons).__name__}, not a list of reasons"
            raise JobError(msg)
        return [str(reason) for reason in reasons]


def _positional(function: Callable[..., object]) -> int:
    kinds = {inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD}
    return sum(parameter.kind in kinds for parameter in inspect.signature(function).parameters.values())


def _takes(function: Callable[..., object], count: int) -> bool:
    return _positional(function) == count


def listed() -> dict[str, str]:
    """Every job the installed packages list, by name: its module path."""
    return {entry.name: entry.value for entry in entry_points(group=GROUP)}


def load(reference: str) -> Job:
    """A job by its entry point name, or by its module path, as `jobs.positions.job`."""
    jobs = listed()
    module = jobs.get(reference, reference)
    try:
        imported = importlib.import_module(module)
    except ModuleNotFoundError as error:
        if error.name is not None and (error.name == module or module.startswith(f"{error.name}.")):
            msg = f"no job named {reference!r}: the installed packages list {sorted(jobs) or 'none'}, and it is not a module path"
            raise JobError(msg) from error
        raise
    return read(imported)


def read(module: ModuleType) -> Job:
    """The contract a job module exports."""
    names = {value: name for name, value in listed().items()}
    where = module.__name__

    def exported[T](attribute: str, base: type[T]) -> type[T] | None:
        value = getattr(module, attribute, None)
        if value is None:
            return None
        if not (isinstance(value, type) and issubclass(value, base)):
            msg = f"{where}.{attribute} is not a subclass of jf.{base.__name__}"
            raise JobError(msg)
        return value

    meta = getattr(module, "Meta", None)
    if not isinstance(meta, Meta):
        msg = f"{where} exports no Meta = jf.Meta(owner=jf.Owner(...), runbook=...): every job says who owns it and what breaks when it fails"
        raise JobError(msg)
    inputs, outputs, params = exported("Inputs", Inputs), exported("Outputs", Outputs), exported("Params", Params)
    if inputs is None or outputs is None:
        msg = f"{where} exports no {'Inputs' if inputs is None else 'Outputs'}, a subclass of jf.{'Inputs' if inputs is None else 'Outputs'}"
        raise JobError(msg)
    for name, dataset in inputs.declared().items():
        if dataset.per is not None:
            msg = f"{where}: input {name!r} declares per={dataset.per!r}, which batch jobs do not use because they do not pass portfolios"
            raise JobError(msg)
    transform = getattr(module, "transform", None)
    if not callable(transform) or _positional(transform) not in {1, 2}:
        msg = f"{where} exports no transform(inputs) -> Outputs, or transform(inputs, params) -> Outputs"
        raise JobError(msg)
    check = getattr(module, "check", None)
    if check is not None and (not callable(check) or _positional(check) not in {2, 3}):
        msg = f"{where}'s check is not check(inputs, outputs) -> list[str], or check(inputs, outputs, params)"
        raise JobError(msg)
    if params is None and (_takes(transform, 2) or (check is not None and _takes(check, 3))):
        msg = f"{where}'s transform or check takes params, and it exports no Params: declare class Params(jf.Params), or drop the argument"
        raise JobError(msg)
    if module.__file__ is None:
        msg = f"{where} is not a file"
        raise JobError(msg)
    return Job(name=names.get(where, where), module=where, meta=meta, params=params, inputs=inputs, outputs=outputs, transform=transform, check=check, directory=Path(module.__file__).resolve().parent)
