import pandas as pd
from minicli import command
from sonata_writer import write_edges
from pathlib import Path
import tqdm


def parquet_to_sonata(parquet_dir: Path, out_file: Path, population_name: str):
    edges = []
    for parquet_file in tqdm.tqdm(list(parquet_dir.glob('*.parquet'))):
        edges.append(pd.read_parquet(parquet_file).rename(columns={
            'source_node_id': '@source_node',
             'target_node_id': '@target_node'})
            )
    edges = pd.concat(edges)
    print(edges.head())
    write_edges(
        {population_name: edges},
        out_file)

command(parquet_to_sonata)