import luigi
from importlib import resources
from pathlib import Path
from circuits.simulation_analysis import synapses_per_connection, pathway_edges, all_mtypes
from connectome_manipulator.connectome_manipulation.manipulation.conn_correlation import\
    _rewire_based_on_rcorr, _determine_structurally_viable, _calculate_response_correlation, _load_activity
import subprocess
from multiprocessing import Pool
import json
from tqdm.contrib.itertools import product
import tqdm as tqdm
import bluepysnap as bp
import pandas as pd
import numpy as np
import analysis_neuro.analyses as ana
from analysis_neuro import io
import bluebrain_models
import fz_td_recipe
from lazy import lazy



DELAY_MODEL = {
    "model": "LinDelayModel",
    "delay_mean_coeff_a": 0.1, # base delay for release of transmitter
    "delay_mean_coeff_b": 1/300, # delay per um3 axon
    "delay_std": 0,
    "delay_min": 0.1
}


def _group_source(edges_table, normalized_rates, struct_table, pid=0):
    tot = len(edges_table['source_mtype'].unique())
    activity = _load_activity(normalized_rates)
    for source_mtype, prev_edges in edges_table.groupby('source_mtype'):
        pathway_struct = struct_table.etl.q({'source_mtype': source_mtype})
        if len(prev_edges) > 0:
            yield activity, prev_edges, pathway_struct, DELAY_MODEL

def _rewire_pathway(activity, prev_edges, struct_edges, delay_model):
    n_appositions = _determine_structurally_viable(struct_edges, prev_edges)
    rcorr = _calculate_response_correlation(activity, n_appositions.index)
    return _rewire_based_on_rcorr(
        prev_edges, rcorr, n_appositions, delay_model, struct_edges)
        
def _rewire_pathway_multi(args):
    return _rewire_pathway(*args)

def rewire_to_mtype(circuit_config, struct_config, post_mtype, edge_pop, output, normalized_rates, parallel=True, pid=0):

    edges = bp.Circuit(circuit_config).edges[edge_pop]
    tgt_nodes = edges.source.ids({'mtype': post_mtype})
    struct = bp.Circuit(struct_config).edges[edge_pop]
    edges_table = edges.afferent_edges(tgt_nodes, properties=allproperties(edges))
    struct_table = struct.afferent_edges(tgt_nodes, properties=allproperties(struct))
    assert all(np.isin(edges_table['@target_node'], tgt_nodes))
    assert all(np.isin(struct_table['@target_node'], tgt_nodes))
    mtypes = edges.source.get(properties=['mtype'])['mtype']

    edges_table['source_mtype'] = mtypes[edges_table['@source_node']].values
    struct_table['source_mtype'] = mtypes[struct_table['@source_node']].values

    args = _group_source(edges_table, normalized_rates, struct_table, pid=pid)
    if not parallel:
        aff_edges = [_rewire_pathway(*a) for a in args]
    else:
        pool = Pool()
        aff_edges = pool.map(_rewire_pathway_multi, args)
    print("Finished rewiring: concatenate and save")
    pd.concat(aff_edges).reset_index().to_parquet(output)


def allproperties(edges):
    return list(edges.property_names) + ['@source_node', '@target_node']


class RewireToMtype(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    normalized_rates = luigi.Parameter()
    output_path = luigi.Parameter()
    post_mtype = luigi.Parameter()
    account = luigi.Parameter(default='proj148')
    edge_pop = luigi.Parameter(default="V1_neurons__V1_neurons__chemical_synapse") # TODO: shouldn't be necessary
    pid = luigi.IntParameter(default=0)


    def run(self):
        script = Path(__file__).parent / 'scripts' / 'run_pathway_rewiring.py'
        self.output().parent.mkdir(exist_ok=True)
        cmd = (f'srun --account=proj148 --mem=0 --time=8:00:00 --exclusive --partition=prod python {script} ' +
               f'{self.circuit_config_path} {self.struct_config_path} {self.post_mtype} {self.edge_pop} {self.output()} {self.normalized_rates}')
        print("running: ", cmd)
        subprocess.run(
            [cmd],
            shell=True,
            check=True)

    def output(self):
        return Path(self.output_path / "parquet") / f'to-{self.post_mtype}.parquet'
        
    def complete(self):
        return self.output().exists()
            

class RewireBasedOnRCorr(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    normalized_rates = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account = luigi.Parameter(default='proj148')
    edge_pop = luigi.Parameter(default="V1_neurons__V1_neurons__chemical_synapse") # TODO: shouldn't be necessary
    
    def requires(self):
        if len(self.pathways) == 0:
            mtypes = all_mtypes(self.circuit_config_path)
            pathways = [(pre_mt, post_mt) for pre_mt in mtypes for post_mt in mtypes]
        else:
            pathways = self.pathways
        pathways = pd.DataFrame(pathways, columns=['pre', 'post'])
        return (
            self.clone(
                RewireToMtype,
                pid=pid,
                post_mtype=post)
            for pid, (post, pre) in enumerate(pathways.groupby('post')['pre'])
        )

    def output(self):
        return Path(self.output_path) / 'edges.h5', Path(self.output_path) / 'circuit_config.json'
    
    def run(self):
        edges = bp.Circuit(self.circuit_config_path).edges[self.edge_pop]
        # from connectome_manipulator.connnectome_manipulation.converters import parquet_to_sonata
        out_edges, out_config = self.output()
        nodes = (_nodes_to_series(edges.source), _nodes_to_series(edges.target))
        parquet_to_sonata(
            Path(self.output_path) / 'parquet',
            out_edges,
            nodes,
            'hh',
            keep_parquet=True,
            population_name=self.edge_pop
        )
        config = json.loads(Path(self.circuit_config_path).read_text())
        config['networks']['edges'][0]['edges_file'] = str(out_edges)
        config['manifest']['$BASE_DIR'] = Path(self.circuit_config_path).parent
        out_config.write_text(json.dumps(config, indent=4))

    def complete(self):
        return all(o.exists() for o in self.output())


def _nodes_to_series(nodes):
    return pd.Series(nodes.ids(), name=nodes.population_name)


# TODO: general-purpose histogram plotter
def _plot_pathway_histograms(x, y, hue):
    import matplotlib.pyplot as plt
    figs = {}
    for pathway in np.unique(x):
        in_pathway = x == pathway
        fig = plt.figure()
        for hue in np.unique(hue[in_pathway]):
            fig.hist(y[in_pathway])
        figs[str(pathway)] = fig
        plt.title(str(pathway))

    plt.xlabel(y.name)
    plt.ylabel("frequency")
    return figs


class VerifyRewiredNsyn(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    normalized_rates = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter([])
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(RewireBasedOnRCorr)

    def run(self):
        synconn_comparator = ana.Analysis(
            measurement=ana.terms.SYNAPSES_PER_CONNECTION,
            observations=pd.DataFrame([{
                **self._pathway_parameters(pathway)
            } for pathway in self.pathways]),
            plotter=_plot_pathway_histograms,
            stats=ana.stats.mann_whitney_u
        )
        input_model = bluebrain_models.BBPCircuit(self.circuit_config_path)
        # TODO: self.input()?
        output_model = bluebrain_models.BBPCircuit(self.output_path / "circuit_config.json")

        results = synconn_comparator(input_model, output_model)
        io.save_result(results, self.output_path / "nsyn_verification")


class VerifyRewiredConn(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    normalized_rates = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter([])
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(RewireBasedOnRCorr)

    def run(self):
        connprob_comparator = ana.Analysis(
            measurement=ana.terms.CONNECTION_PROBABILITY,
            observations=pd.DataFrame([{
                **self._pathway_parameters(pathway)
            } for pathway in self.pathways]),
            plotter=ana.plots.crossplot,
            stats=ana.stats.binom_test
        )
        input_model = bluebrain_models.BBPCircuit(self.circuit_config_path)
        # TODO: self.input()?
        output_model = bluebrain_models.BBPCircuit(self.output_path / "circuit_config.json")

        results = connprob_comparator(input_model, output_model)
        io.save_result(results, self.output_path / "connprob_verification")


class VerifyRewiredGsyn(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    # TODO: what was the pattern to deal with this again?
    normalized_rates = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account=luigi.Parameter(default='proj148')

    def run(self):
        #TODO: conductance
        pass


class VerifyRewired(luigi.Task):


    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    normalized_rates = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(VerifyRewiredConn), self.clone(VerifyRewiredNsyn)



class ValidateRcorrRewiring(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    normalized_rates = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account=luigi.Parameter(default='proj148')

    def requires(self):

        return self.clone(
            VerifyRewired,
            output_path=self.output().parent,
        )

    def input(self):
        return self.requires().output()

    def output(self):
        return Path(self.output_path) / "validation_report"

    def complete(self):
        return self.output().exists()

    def run(self):
        model = bluebrain_models.BBPCircuit(self.input())
        validation_result = ana.cossell_correlation_psp_2015(model)
        result = self.experiment_mismatch(validation_result)
        io.save_result(result, self.output())
        pass

