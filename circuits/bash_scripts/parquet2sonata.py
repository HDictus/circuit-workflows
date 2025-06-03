import pandas as pd
from pathlib import Path
from minicli import command
from connectome_manipulator.connectome_manipulation.converters import parquet_to_sonata, create_parquet_metadata


def parquet2sonata(parq: Path, sonata: Path, src_pop: str, tgt_pop: str, n_src: int, n_tgt: int):
    # TODO: programmatic pop names
    # TODO: use a sbatch script for all parquet to sonata conversion: it needs an independent allocation.
    print("Writing metadata")
    nodes = (pd.Series(range(n_src), name=src_pop), pd.Series(range(n_tgt), name=tgt_pop))
    create_parquet_metadata(parq, nodes)
    assert (parq / '_metadata').exists()


command(parquet2sonata)
