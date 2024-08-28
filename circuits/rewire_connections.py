import luigi
from importlib import resources
from pathlib import Path
from circuits.simulation_analysis import synapses_per_connection, pathway_edges, all_mtypes
import circuits.simulation_analysis as analyze
from connectome_manipulator.connectome_manipulation.manipulation.conn_correlation import\
    _rewire_based_on_rcorr, _determine_structurally_viable, _calculate_response_correlation, _load_activity
from circuits.simulate import AnalyzeNaturalImages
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


def _group_source(edges_table, activity, struct_table, pid=0):
    tot = len(edges_table['source_mtype'].unique())
    grped = struct_table.groupby('source_mtype')
    for source_mtype, prev_edges in edges_table.groupby('source_mtype'):
        try:
            pathway_struct = grped.get_group(source_mtype)
        except KeyError:
            continue
        if len(prev_edges) > 0:
            yield activity, prev_edges, pathway_struct, DELAY_MODEL

def _rewire_pathway(activity, prev_edges, struct_edges, delay_model):
    n_appositions = _determine_structurally_viable(struct_edges, prev_edges)
    rcorr = _calculate_response_correlation(activity, n_appositions.index)
    return _rewire_based_on_rcorr(
        prev_edges, rcorr, n_appositions, delay_model, struct_edges)
        
def _rewire_pathway_multi(args):
    return _rewire_pathway(*args)


def _empty(output_path):
    return output_path.parent / (output_path.name + '.empty')


def rewire_to_mtype(circuit_config, struct_config, post_mtype, edge_pop, output: Path, normalized_rates, parallel=True, pid=0):
    print("starting")
    edges = bp.Circuit(circuit_config).edges[edge_pop]
    struct = bp.Circuit(struct_config).edges[edge_pop]
    tgt_nodes = edges.source.ids({'mtype': post_mtype})
    aff_edges = []
    chunk_size = 1000
    for chunk in np.array_split(tgt_nodes, max(1, len(tgt_nodes)//chunk_size)):
        aff_edges = _rewire_to_tgids(edges, struct, chunk, normalized_rates, output, parallel, pid)
    print("\n\n\n\nFinished rewiring: concatenate and save\n\n\n")
    aff_edges = pd.concat(aff_edges).sort_values(['@target_node', '@source_node'])
    aff_edges['edge_type_id'] = 0
    aff_edges.reset_index().drop(columns='source_mtype').rename(columns={
        '@source_node': 'source_node_id',
        '@target_node': 'target_node_id'}).to_parquet(output)


def _rewire_to_tgids(edges, struct, tgt_nodes, normalized_rates, output, parallel, pid):
    edges_table = edges.afferent_edges(tgt_nodes, properties=allproperties(edges))
    if len(edges_table) == 0:
        _empty(output).touch()
        return
    struct_table = struct.afferent_edges(tgt_nodes, properties=allproperties(struct))
    print("restricted")
    assert all(np.isin(edges_table['@target_node'], tgt_nodes))
    assert all(np.isin(struct_table['@target_node'], tgt_nodes))
    mtypes = edges.source.get(properties=['mtype'])['mtype']
    edges_table['source_mtype'] = mtypes[edges_table['@source_node']].values
    struct_table['source_mtype'] = mtypes[struct_table['@source_node']].values

    print("grouping")
    activity =_load_activity(normalized_rates)
    args = _group_source(edges_table, activity, struct_table, pid=pid)
    del struct_table
    del edges_table
    if not parallel:
        aff_edges = [_rewire_pathway(*a) for a in args]
    else:
        pool = Pool(32)
        aff_edges = pool.map(_rewire_pathway_multi, args)
    return aff_edges

def allproperties(edges):
    return list(edges.property_names)


class RewireToMtype(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    output_path = luigi.Parameter()
    post_mtype = luigi.Parameter()
    account = luigi.Parameter(default='proj148')
    edge_pop = luigi.Parameter(default="VISp_neurons__VISp_neurons__chemical_synapse") # TODO: shouldn't be necessary
    # must be a task that outputs normalized firing rates
    sim_correlation_task = luigi.TaskParameter(default=AnalyzeNaturalImages)

    def requires(self):
        return self.clone(self.sim_correlation_task)

    def run(self):
        script = Path(__file__).parent / 'scripts' / 'run_pathway_rewiring.py'
        normalized_rates = self.requires().output()
        self.output().parent.parent.mkdir(exist_ok=True)
        self.output().parent.mkdir(exist_ok=True)
        cmd = (f'srun --account=proj148 --mem=0 --time=8:00:00 --exclusive --partition=prod python {script} ' +
               f'{self.circuit_config_path} {self.struct_config_path} {self.post_mtype} {self.edge_pop} {self.output()} {normalized_rates} ' +
               f' &> {self.post_mtype}.log'
        )
        print("running: ", cmd)
        subprocess.run(
            [cmd],
            shell=True,
            check=True)

    def output(self):
        return Path(self.output_path / "parquet") / f'to-{self.post_mtype}.parquet'
        
    def complete(self):
        return self.output().exists() or _empty(self.output()).exists()
            

class RewireBasedOnRCorr(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account = luigi.Parameter(default='proj148')
    edge_pop = luigi.Parameter(default="VISp_neurons__VISp_neurons__chemical_synapse") # TODO: shouldn't be necessary
    
    def requires(self):
        pathways = _default_pathways(self)
        pathways = pd.DataFrame(pathways, columns=['pre', 'post'])
        return (
            self.clone(
                RewireToMtype,
                post_mtype=post,
                output_path=self.output_path)
            for pid, (post, pre) in enumerate(pathways.groupby('post')['pre'])
        )

    @property
    def output_path(self):
        return Path(self.circuit_config_path).parent / "rewiring_by_tgid_max_rcorr_full_field"
    
    def output(self):
        return Path(self.output_path) / 'edges.h5', Path(self.output_path) / 'circuit_config.json'
    
    def run(self):
        edges = bp.Circuit(self.circuit_config_path).edges[self.edge_pop]
        from connectome_manipulator.connectome_manipulation.converters import parquet_to_sonata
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
        prev_base = Path(config['manifest']['$BASE_DIR'])
        new_base = Path(self.circuit_config_path).parent / prev_base
        config['manifest']['$BASE_DIR'] = str(new_base.resolve())
        out_config.write_text(json.dumps(config, indent=4))

    def complete(self):
        return all(o.exists() for o in self.output())


def _nodes_to_series(nodes):
    return pd.Series(nodes.ids(), name=nodes.name)


# TODO: general-purpose histogram plotter
def _plot_pathway_histograms(x, y, hue):
    import matplotlib.pyplot as plt
    figs = {}
    for pathway in np.unique(x):
        in_pathway = x == pathway
        fig = plt.figure()
        for huething in np.unique(hue[in_pathway]):
            finite = y[in_pathway]
            finite = finite[np.isfinite(finite)]
            plt.hist(finite, label=str(huething))
        figs[str(pathway)] = fig
        plt.title(str(pathway))

    plt.xlabel(y.name)
    plt.ylabel("frequency")
    return figs


def _pathway_parameters(pathway):
    pre, post = pathway
    return {ana.terms.COLUMN_RADIUS: 100,
            ana.terms.PRESYNAPTIC + ana.terms.MTYPE: pre,
            ana.terms.POSTSYNAPTIC + ana.terms.MTYPE: post}


class VerifyRewiredNsyn(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pathways = luigi.ListParameter([])
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(RewireBasedOnRCorr)

    def run(self):
        synconn_comparator = ana.Analysis(
            measurement=ana.terms.SYNAPSES_PER_CONNECTION,
            observations=pd.DataFrame([{
                **_pathway_parameters(pathway)
            } for pathway in _default_pathways(self)]),
            plotter=ana.plots.crossplot,
            stats=ana.stats.mann_whitney_u,
            verdict=ana.stats.PooledPValueThreshold(0.05)
        )
        input_model = bluebrain_models.BBPCircuit(self.circuit_config_path, label='before')
        # TODO: self.input()?
        output_model = bluebrain_models.BBPCircuit(self.output_path() / "circuit_config.json", label='after')

        results = synconn_comparator(output_model, input_model)
        io.save_result(results, self.output())

    def output_path(self):
        return Path(self.requires().output()[0]).parent

    def output(self):
        return Path(self.output_path()) / "nsyn_verification"
        
    def complete(self):
        return self.output().exists()

        
def _default_pathways(obj):
    if len(obj.pathways) == 0:
        mtypes = all_mtypes(obj.circuit_config_path)
        return [(pre_mt, post_mt) for pre_mt in mtypes for post_mt in mtypes]
    return obj.pathways


class VerifyRewiredConn(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pathways = luigi.ListParameter([])
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(RewireBasedOnRCorr)

    def run(self):
        connprob_comparator = ana.Analysis(
            measurement=ana.terms.CONNECTION_PROBABILITY,
            observations=pd.DataFrame([{
                **_pathway_parameters(pathway)
            } for pathway in _default_pathways(self)]),
            plotter=ana.plots.crossplot,
            stats=ana.stats.binom_test,
            verdict=ana.stats.PooledPValueThreshold(0.05)
        )
        # TODO: the caching of bbpcircuit would mke it more efficient to run all the verificatons in th same task
        # TODO: maybe we can do some sort of on-disk caching that can then be reused?
        input_model = bluebrain_models.BBPCircuit(self.circuit_config_path, label='before')
        # TODO: self.input()?
        output_model = bluebrain_models.BBPCircuit(self.output_path() / "circuit_config.json", label='after')

        results = connprob_comparator(output_model, input_model)
        io.save_result(results, self.output())

    def output_path(self):
        return Path(self.requires().output()[0]).parent
    
    def output(self):
        return self.output_path() / "connprob_verification"

    def complete(self):
        return self.output().exists()


class VerifyRewiredGsyn(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    # TODO: what was the pattern to deal with this again?
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account=luigi.Parameter(default='proj148')

    def run(self):
        #TODO: conductance
        pass


class VerifyRewired(luigi.WrapperTask):


    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(VerifyRewiredConn), self.clone(VerifyRewiredNsyn)



class ValidateRcorrRewiring(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(
            VerifyRewired,
            output_path=self.output().parent,
        )

    def input(self):
        return self.requires().output()

    def output_path(self):
        return Path(self.requires().output()[0]).parent

    def output(self):
        return Path(self.output_path()) / "validation_report"

    def complete(self):
        return self.output().exists()

    def run(self):
        model = bluebrain_models.BBPCircuit(self.input())
        validation_result = ana.cossell_correlation_psp_2015(model)
        result = self.experiment_mismatch(validation_result)
        io.save_result(result, self.output())
        pass

