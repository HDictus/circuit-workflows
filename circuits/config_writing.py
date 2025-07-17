"""Methods for creating configurations for circuit building and calibration."""
from pathlib import Path
#from bluepy_configfile.configfile import BlueConfigFile
import bluepysnap as bp
import json
import yaml


def node_pop_name(region):
    """Name of a node population corresponding to region."""
    return f"{region}_neurons"


def edge_pop_name(src_region, tgt_region=None):
    """Name of an edge population corresponding to region."""
    if tgt_region is None:
        tgt_region = src_region
    src_node_pop = node_pop_name(src_region)
    tgt_node_pop = node_pop_name(tgt_region)
    return f"{src_node_pop}__{tgt_node_pop}__chemical_synapse"


def create_manifest(bioname_path, atlas_path, region, hemisphere='both'):
    """Create a MANIFEST.yaml file in the given bioname for the given atlas."""
    emodels = str(bioname_path / 'emodels')
    man = {
        "common":{
            "atlas": str(atlas_path),
           "region": region,
           "synthesis": True,
           "morph_release": '/gpfs/bbp.cscs.ch/project/proj148/axon_morph_release',
           "emodel_release": emodels,
           "node_population_name": node_pop_name(region),
           "edge_population_name": edge_pop_name(region),
           "synthesize_emodel_release": emodels
        },
       "place_cells": {
           "soma_placement": 'basic',
           "density_factor": 1.0,
           "atlas_property": {
               "region": '~brain_regions_no_layers',
               "hemisphere": 'FAST-HEMISPHERE'},
            #"TODO": layer will depend on region
           "sort_by": ['region', 'hemisphere', 'layer', 'mtype', 'etype'],
           "seed": 0},
       "choose_morphologies": {
           "scales": [0.6, 0.7, 0.8, 0.9, 1.0, 1.1, 1.2, 1.3],
           "alpha": 1.0,
           "seed": 0},
       "assign_morphologies": {
           "max_drop_ratio": 0.1,
           "seed": 0},
       "synthesize_morphologies": {
           "max_drop_ratio": 0.1,
           "seed": 42,
           "scaling_jitter_std": 0.2,
           "rotational_jitter_std": 10.0,
           "out_debug_data": 'synthesis_debug.pkl',
           "log_level": 'info',
           "max_files_per_dir": 10000},
       "node_sets": {
           "targets": 'targets.yaml'}
    }

    if hemisphere != 'both':
        man['common']['mask'] =  f'{hemisphere}-hemisphere'
    return man


def create_cluster_config(account):
    """Create a configuration specifying the resources to use for circuit building."""
    return {
        "__default__": {
            "salloc": f"-A {account} -p prod_small --time=2:00:00 --mem=0"
        },
        "synthesize_morphologies": {
            "salloc": f"-A {account} -p prod -C clx --tasks-per-node 32 --mem 0 --time 8:00:00",
            "env_vars": {
                "DASK_DISTRIBUTED__LOGGING__DISTRIBUTED": "info",
                "DASK_DISTRIBUTED__WORKER__USE_FILE_LOCKING": "False",
                "DASK_DISTRIBUTED__WORKER__MEMORY__TARGET": "False",
                "DASK_DISTRIBUTED__WORKER__MEMORY__SPILL": "False",
                "DASK_DISTRIBUTED__WORKER__MEMORY__PAUSE": "0.80",
                "DASK_DISTRIBUTED__WORKER__MEMORY__TERMINATE": "0.95",
                "DASK_DISTRIBUTED__WORKER__MULTIPROCESSING_METHOD": "spawn",
                "DASK_DISTRIBUTED__WORKER__DAEMON": "True",
                "DASK_DISTRIBUTED__ADMIN__TICK__LIMIT": "3h",
                "DASK_DISTRIBUTED__WORKER__PROFILE__INTERVAL": "10000ms",
                "DASK_DISTRIBUTED__WORKER__PROFILE__CYCLE": "1000000ms",
                "DASK_DISTRIBUTED__COMM__TIMEOUTS__TCP": "200000ms",
                "DASK_DISTRIBUTED__COMM__TIMEOUTS__CONNECT": "200000ms"
            }
        },
        
        "adapt_emodels": {
            "salloc": f"-A {account} -p prod -C nvme -n1000 --mem 0 --time 24:00:00",
            "env_vars": {
                "DASK_DISTRIBUTED__LOGGING__DISTRIBUTED": "info",
                "DASK_DISTRIBUTED__WORKER__USE_FILE_LOCKING": "False",
                "DASK_DISTRIBUTED__WORKER__MEMORY__TARGET": "False",
                "DASK_DISTRIBUTED__WORKER__MEMORY__SPILL": "False",
                "DASK_DISTRIBUTED__WORKER__MEMORY__PAUSE": "0.80",
                "DASK_DISTRIBUTED__WORKER__MEMORY__TERMINATE": "0.95",
                "DASK_DISTRIBUTED__WORKER__MULTIPROCESSING_METHOD": "spawn",
                "DASK_DISTRIBUTED__WORKER__DAEMON": "True",
                "DASK_DISTRIBUTED__ADMIN__TICK__LIMIT": "3h",
                "DASK_DISTRIBUTED__WORKER__PROFILE__INTERVAL": "10000ms",
                "DASK_DISTRIBUTED__WORKER__PROFILE__CYCLE": "1000000ms",
                "DASK_DISTRIBUTED__COMM__TIMEOUTS__TCP": "200000ms",
                "DASK_DISTRIBUTED__COMM__TIMEOUTS__CONNECT": "200000ms"
            }
        },
        "compute_currents": {
            "salloc": f"-A {account} -p prod -C clx -n1000 --mem 0 --time 24:00:00",
            "env_vars": {
                "DASK_DISTRIBUTED__LOGGING__DISTRIBUTED": "info",
                "DASK_DISTRIBUTED__WORKER__USE_FILE_LOCKING": "False",
                "DASK_DISTRIBUTED__WORKER__MEMORY__TARGET": "False",
                "DASK_DISTRIBUTED__WORKER__MEMORY__SPILL": "False",
                "DASK_DISTRIBUTED__WORKER__MEMORY__PAUSE": "0.80",
                "DASK_DISTRIBUTED__WORKER__MEMORY__TERMINATE": "0.95",
                "DASK_DISTRIBUTED__WORKER__MULTIPROCESSING_METHOD": "spawn",
                "DASK_DISTRIBUTED__WORKER__DAEMON": "True",
                "DASK_DISTRIBUTED__ADMIN__TICK__LIMIT": "3h",
                "DASK_DISTRIBUTED__WORKER__PROFILE__INTERVAL": "10000ms",
                "DASK_DISTRIBUTED__WORKER__PROFILE__CYCLE": "1000000ms",
                "DASK_DISTRIBUTED__COMM__TIMEOUTS__TCP": "200000ms",
                "DASK_DISTRIBUTED__COMM__TIMEOUTS__CONNECT": "200000ms"
            }
        },
        "choose_morphologies": {
            "salloc": f"-A {account} -p prod --nodes 10 --time=5:00:00 --mem=0"
        },
        "assign_emodels": {
            "salloc": f"-A {account} -p prod_small --time 1:30:00 --mem 32G"
        },
        "touchdetector": {
            "jobname": "td",
            "salloc": (f"-A {account} -p prod --nodes 128 --cpus-per-task 4"
                       " --time 18:00:00 --mem 0 --exclusive")
        },
        "touch2parquet": {
            "salloc": f"-A {account} -p prod -C cpu -n64 --time 1:00:00 --mem 0"
        },
        "spykfunc_s2f": {
            "salloc": f"-A {account} -p prod -C nvme -c 72 -N8 --exclusive --mem 0 --time 18:00:00"
        },
        "spykfunc_s2s": {
            "salloc": f"-A {account} -p prod -C nvme -N8 --exclusive --mem 0 --time 2:00:00"
        },
        "spatial_index_segment": {
            "jobname": "segment_index",
            "salloc": f"-A {account} -p prod --constraint=cpu --time 24:00:00 -n 257 --mem 0 --exclusive"
        },
        "spatial_index_synapse": {
            "jobname": "synapse_index",
            "salloc": f"-A {account} -p prod --constraint=cpu --time 24:00:00 -n 129 --mem 0 --exclusive"
        },
        "parquet_to_sonata": {
            "salloc": f"-A {account} -p prod -C cpu -n64 --time 2:00:00 --mem 0"
        }
    }


def create_s2f_calibration_dicts(bioname_path, region, hemisphere):
    """Create the list of dict that goes in s2f.yaml for given region, hemisphere"""
    tgt_300 = "SM-column-300um" #"{region}@{hemisphere}-central_column-300.0um"
    tgt_100 = "SM-column-100um"
    return [
        {
            "estimate_syns_con": {
                "formula": "6 * ((n - 1) ** 0.5) - 1",
                "formula_ee": "1.5 * n",
                "max_value": 25.0,
                "sample": {
                    "post": f,
                    "pre": f"{region}@{hemisphere}-central_column-300.0um",
                    "size": 10000
                }
            }
        },
        {
            "experimental_syns_con": {
                "bio_data": str(Path(bioname_path) / "s2f_data" /\
                    "nsyn_per_connection_20240416.tsv"),
            }
        },
        {
            "estimate_bouton_reduction": {
                "bio_data": str(Path(bioname_path) / "s2f_data" / "bouton_density_20161102.tsv"),
                "sample": {
                    "assume_syns_bouton": 1.0,
                    "mask": f"{region}@{hemisphere}-central_column-300.0um",
                    "size": 10000,
                    "target": f"{region}@{hemisphere}-central_column-300.0um"
                }
            }
        },
        {
            "estimate_individual_bouton_reduction": {
                "bio_data": str(Path(bioname_path) / "s2f_data" / "bouton_density_20161102.tsv"),
                "sample": {
                    "assume_syns_bouton": 1.0,
                    "mask": f"{region}@{hemisphere}-central_column-300.0um",
                    "size": 1000,
                    "target": f"{region}@{hemisphere}-central_column-300.0um"
                }
            }
        },
        {
            "generalized_cv": {
                "cv": 0.32
            }
        },
        {
            "override_mtype": {
                "bouton_reduction_factor": 1.0,
                "mtype_pattern": "CHC",
                "pMu_A": 0.0,
                "p_A": 1.0
            }
        }
    ]

def copy_nodesets_to_targets(circuit_config: Path, node_sets: Path, target_path):
    circuit = bp.Circuit(circuit_config)
    sets = json.load(open(node_sets))

    targettext = ""
    for name, node_set in sets.items():
        ids = circuit.nodes[circuit.nodes.population_names[0]].ids(node_set)
        idstring = 'a' + ' a'.join([str(i) for i in ids])
        targettext += f"\nTarget Cell {name}\n "+"{ \n  "  + idstring  + "\n}\n"

    with open(target_path, 'w') as targetfile:
        targetfile.write(targettext)


def write_blueconfig(circuit_config: Path, bioname: Path, blueconfig_path, region):
    """For the moment s2f-recipe and psp-validation don't support sonata configs.

    As a temporary workaround, we write a blueconfig blueconfig_path
    """
    # TODO: population names should be region specific
    # s.t. we can write an old circuitconfig for a particular population of a whole sonata circuit
    config_dict = json.load(open(circuit_config, 'r'))
    manifest = yaml.load(open(bioname / 'MANIFEST.yaml', 'r'), Loader=yaml.SafeLoader)
    population = node_pop_name(region)
    oldstyle_config = {
        'Run': {
            'Default': {
                'CircuitPath': str(bioname.parent.resolve()),
                'CellLibraryFile': config_dict['networks']['nodes'][0]['nodes_file'].replace('$BASE_DIR', str(circuit_config.parent)),
                'MorphologyPath': str(bioname.parent / "morphologies" / population),
                'MorphologyType': 'asc',
                "METypePath": manifest['common']['synthesize_emodel_release'] + '/hoc_files',
                "nrnPath": config_dict['networks']['edges'][0]['edges_file'].replace('$BASE_DIR', str(circuit_config.parent)),
                "Atlas": manifest['common']['atlas'],
                "BioName": str(bioname.resolve())
            }
        }
    }
    copy_nodesets_to_targets(
        circuit_config,
        circuit_config.parent / 'node_sets.json', 
        blueconfig_path.parent / 'start.target')

    configfile = BlueConfigFile()
    configfile.parse_dict(oldstyle_config)
    with open(blueconfig_path, 'w') as cfgfile:
        cfgfile.write(str(configfile))


def write_psp_simconfig(circuit_config: Path, sim_config_path: Path):
    
    base = {
        "run": {
            "tstop": 1000.0,
            "dt": 0.025,
            "random_seed": 12345
        },
        
        "target_simulator": "NEURON",
        "network": str(circuit_config.resolve()),
        "conditions": {
            "randomize_gaba_rise_time": True
        },
        
    }

    sim_config_path.write_text(json.dumps(base, indent=4))
    return sim_config_path
