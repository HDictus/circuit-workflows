from minicli import command
from pathlib import Path
import bluepysnap as bp
import numpy as np
import json


def find_edge_file(edges, pop):
    for edge in edges:
        if pop in edge['populations']:
            return edge['edges_file']

        
def save_synapses(synapses, name):
    print("saving to ", name)
    synapses['edge_type_id'] = 0
    synapses.sort_values(['@target_node', '@source_node']).rename(columns={
        '@source_node': 'source_node_id',
        '@target_node': 'target_node_id'}).to_parquet(parquet / name)

def _nodes_to_series(nodes): 
    print(nodes.name)
    return pd.Series(nodes.ids(), name=nodes.name)  

def sort_connectome(circuit_config_path: Path, pop_name: str):
    config = json.loads(circuit_config_path.read_text())
    edges_file = Path(find_edge_file(config['networks']['edges'], pop_name))
    parquet = edges_file.parent / 'sorted-parquet'
    parquet.mkdir()
    circuit = bp.Circuit(circuit_config_path)
    edges = circuit.edges[pop_name]
    n_tgt = edges.target.ids().max()
    chunk_size = 50000
    for n in range(0, n_tgt, chunk_size):
        ids = np.arange(n, n+chunk_size)
        syns = edges.afferent_edges(ids, properties=edges.property_names)
        syns = syns.sort_values(['@target_node', '@source_node'])
        name = parquet / f"{n:08d}.parquet"
        print(name)
        save_synapses(syns, name)
    from connectome_manipulator.connectome_manipulation.converters import parquet_to_sonata 
    nodes = (_nodes_to_series(edges.source), _nodes_to_series(edges.target))                                                                                                                            
    parquet_to_sonata(                                                                                                                                                                                  
        parquet,                                                                                                                                                             
        edges_file,
        nodes,                                                                                                                                                                                          
        'hh',                                                                                                                                                                                           
        keep_parquet=True,                                                                                                                                                                            
        population_name=edges.name                                                                                                                                                              
    )

command(sort_connectome)
