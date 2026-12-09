# Frames are pandas, with every column Arrow-backed except floats

Version 0.1.0 used polars, because pandas' numpy-backed columns turn an integer column with a null into floats and a
decimal column into Python objects, and an batch job must move values exactly. Job authors already write pandas, and
Arrow-backed columns (`pd.ArrowDtype`) keep those values exact, so the reason for polars no longer holds. Frames are
pandas, a float column is numpy's float64, every other column is Arrow-backed, and no column is `object`.

## Considered options

- **polars**, as 0.1.0 did: exact types by default, but a second dataframe library for authors who know pandas.
- **pandas with numpy-backed columns**: what most pandas code uses, and it loses nullable integers and decimals.
