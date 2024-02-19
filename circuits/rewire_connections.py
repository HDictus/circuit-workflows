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



class WriteManipulatorConfig(luigi.Task):

    config_template = Path(resources.path('circuits.templates', 'rewire-rcorr.tmpl'))

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    response_correlation = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    edge_pop = luigi.Parameter(default="V1_neurons__V1_neurons__chemical_synapse") # TODO: shouldn't be necessary

    def run(self):
        circuit_dir = Path(self.circuit_config_path).parent
        circuit_config = Path(self.circuit_config_path).name
        struct_config = Path(self.struct_config_path)
        config_base = {
            "circuit_path": f"{circuit_dir}",
            "circuit_config": f"{circuit_config}",
            "output_path": "test-manip",
            "edges_popul_name": f"{self.edge_pop}",
            "struct_circuit_config": f"{struct_config}",
            "seed": 3210,
            "N_split_nodes": 1,
        }

        # TODO: read the delay from the recipe
        # TODO: breaking this down makes it seem less clear, but there must be a better way
        if len(self.pathways) == 0:
            mtypes = all_mtypes(self.circuit_config_path)
            pathways = [(pre_mt, post_mt) for pre_mt in mtypes for post_mt in mtypes]
        else:
            pathways = self.pathways
        config_base['manip'] = {
            "name": "RewireBasedOnResponseCorrelation",
            'fcts': [self._create_pathway_models(pre, post)
                     for pre, post in tqdm.tqdm(pathways)]}
        self.output().write_text(json.dumps(config_base, indent=4))


    @lazy
    def _circuit_model(self):
        return bluebrain_models.BBPCircuit(self.circuit_config_path)


    @lazy
    def edges(self):
        return bp.Circuit(self.circuit_config_path).edges[self.edge_pop]
    
    def _connections(self, pre, post):
        # This functionaility is repeated over and over
        #   best to have it in one place only : i.e. bluebrain_models
        #   only in this case we have to specify an edgepop, which bb-models doesn't support
        #   so we'd need a PR to make nconns public, easy to use, and also to support specifying an edge pop
        conns = self.edges.pathway_edges(
            source={'mtype': pre},
            target={'mtype': post},
            properties=['@source_node', '@target_node']
        ).assign(nsyn=1).groupby(['@source_node', '@target_node'])['nsyn'].sum()
        return conns

    def _create_pathway_models(self, pre, post):
        # TODO: this method should be unit tested
        # TODO: this should be gotten from a required task from simulation_analysis
        # TODO: to prevent drift across iterations we should re-use the nsyn, nconn, etc. numbers from the original circuit for each iteration.
        #    so circuit_config_path will have to be to the base circuit, only rcorr will be different on each iteration
        # TODO: separate structural from functional constraint
        mtype_rcorr_file = Path(self.response_correlation).parent / f"{pre}-{post}-corr.feather"
        out = {
            "source": "conn_correlation",
            "syn_class": None,
            "rcorr_file": f"{mtype_rcorr_file}",
            "sel_src": {"mtype": pre},
            "sel_dest": {"mtype": post},
            'model_config': {
                "delay_model": {
                    "model": "LinDelayModel",
                    "delay_mean_coeff_a": 0.1, # base delay for release of transmitter
                    "delay_mean_coeff_b": 1/300, # delay per um3 axon
                    "delay_std": 0,
                    "delay_min": 0.1
                    # TODO: get these from the recipe
                    # TODO: can we give LinDelayModel better names?
                }
            }
        }
        return out

    def output(self):
        return Path(self.output_path) / 'manip_config.json'

    def complete(self):
        return self.output().exists()


def cd_by_group(variable, group_by):
    """find the cumulative density of variable, grouped by the corresponding value in group_by"""
    counts = variable.groupby(group_by).value_counts()
    counts.name = 'count'
    counts = counts.reset_index()
    out = {}
    for groupvar, group in counts.groupby(group_by.name):
        cumsums = np.cumsum(
            group.set_index(variable.name).sort_index()['count']
        )
        cumsums /= group['count'].sum()
        intervals = {}
        start = 0.
        for var, cd in cumsums.items():
            intervals[var] = pd.Interval(start, cd)
            start = cd
        out[groupvar] = pd.Series(intervals)
    return out
# TODO: create validateable models of e.g. synapse density
#   and integrate these into the pipeline

# TODO for general usability of VF BBPCircuit:
#    create an object measures_conn = measures(pre=terms.PRESYNAPTIC, post=terms.POSTSYNAPTIC...) --- etc.
#    decorate each method with @measures_conn(terms.CONNECTION_PROBABILITY)
#    or @measures(terms.CONNECTION_PROBABILITY).withargs(**conn_args)
#    if the method recieves kwargs instead of parameters
#    then call the method with a length-1 parameter dataframe and return the measured property value
#    compount properties - like a dict provided for pre - are automatically collapsed to  multiple dataframe columns
#    This makes it convenient for quick-and-dirty analysis
# TODO: problem with this is that it still doesn't affect the signature of the function and it remains
#  awkward to use in e.g. an IDE. Or does it? does the IDE recognise the signature of the decorated method?
# we could instead manually write in the kwargs for each method BUT
#   we would then need to call a method to evaluate them on each method call
#   we would need to add an argument to each method separately after we create support for it
#   The number of keyword arguments to each method will quickly get out of hand.

class RewirePathway(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    response_correlation = luigi.Parameter()
    output_path = luigi.Parameter()
    pre_mtype = luigi.Parameter()
    post_mtype = luigi.Parameter()
    edge_pop = luigi.Parameter(default="V1_neurons__V1_neurons__chemical_synapse") # TODO: shouldn't be necessary

    def run(self):
        script_path = Path(__file__).parent / 'scripts' / 'run_pathway_rewiring.py'
        command = (
            f'srun --account=proj148 --mem=0 --time=1:00:00 python  {script_path} ' +
            f'{self.circuit_config_path} ' +
            f'{self.struct_config_path} ' +
            f'{self.response_correlation} ' +
            f'{self.edge_pop} ' +
            f'{self.pre_mtype} ' +
            f'{self.post_mtype} ' +
            f'{self.output()} '
        )
        print("---\nrunning command:\n", command, "---")
        subprocess.run(
            [command],
            check=True,
            shell=True
        )

    def output(self):
        return _rewired_output(self.output_path, self.pre_mtype, self.post_mtype)

    def complete(self):
        return _rewiring_complete(self.output_path, self.pre_mtype, self.post_mtype)


def _rewired_output(output_path, pre_mtype, post_mtype):
    parquet = Path(output_path) / 'parquet' / f'{pre_mtype}-{post_mtype}.parquet'
    return parquet


def _rewiring_complete(output_path, pre_mtype, post_mtype):
    empty = (Path(self.output_path) / 'empty' / f'{self.pre_mtype}-{self.post_mtype}.empty').exists()
    parquet = _rewired_output(output_path, pre_mtype, post_mtype)
    return parquet.exists() or empty.exists()


def run_pathway_rewiring(circuit_config_path, struct_config_path, response_correlation, edge_pop, pre_mtype, post_mtype, output):
    """Currently the parallelization scheme of connectome-manipulator doesn't work for this usecase, so we use this method o get around it."""
    circ = bp.Circuit(circuit_config_path)
    struct = bp.Circuit(struct_config_path)
    edges_object = circ.edges[edge_pop]
    struct_object = struct.edges[edge_pop]
    prev_edges = edges_object.pathway_edges(
        source={'mtype': pre_mtype},
        target={'mtype': post_mtype},
        properties=['@source_node', '@target_node'] + list(edges_object.property_names)
    )
    if len(prev_edges) == 0:
        emptypath = Path(output).parent.parent / 'empty'
        emptypath.mkdir(exist_ok=True)
        (emptypath / f'{pre_mtype}-{post_mtype}.empty').write_text('No edges')
        return
    struct_edges = struct_object.pathway_edges(
        source={'mtype': pre_mtype},
        target={'mtype': post_mtype},
        properties=['@source_node', '@target_node'] + list(struct_object.property_names)
    )
    
    rcorr = pd.read_feather(response_correlation)
    rcorr = rcorr.set_index(['@source_node', '@target_node'])
    n_appositions = rcorr['n_appositions']
    rcorr = rcorr['r']
    delay_model = {
        "model": "LinDelayModel",
        "delay_mean_coeff_a": 0.1, # base delay for release of transmitter
        "delay_mean_coeff_b": 1/300, # delay per um3 axon
        "delay_std": 0,
        "delay_min": 0.1
        # TODO: get these from the recipe
        # TODO: can we give LinDelayModel better names?
    }
    new_edges = _rewire_based_on_rcorr(
        prev_edges, rcorr, n_appositions, delay_model, struct_edges)
    new_edges.to_parquet(output)


# TODO: should not always be constant
DELAY_MODEL = {
    "model": "LinDelayModel",
    "delay_mean_coeff_a": 0.1, # base delay for release of transmitter
    "delay_mean_coeff_b": 1/300, # delay per um3 axon
    "delay_std": 0,
    "delay_min": 0.1
    # TODO: get these from the recipe
    # TODO: can we give LinDelayModel better names?
}


def _group_source(edges_table, normalized_rates, struct_table, pid=0):
    tot = len(edges_table['source_mtype'].unique())
    activity = _load_activity(normalized_rates)
    for source_mtype, prev_edges in tqdm.tqdm(edges_table.groupby('source_mtype'), total=tot, position=pid):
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
    try:
        assert all(mtypes[edges_table['@target_node'].values] == post_mtype)
        assert all(mtypes[struct_table['@target_node'].values] == post_mtype)
    except ValueError:
        import pdb; pdb.set_trace()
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


"""
class RewireBasedOnRCorr(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    response_correlation = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account=luigi.Parameter(default='proj148')

    debug = True
    
    def requires(self):
        return self.clone(WriteManipulatorConfig)

    def run(self):
        config = self.requires().output()
        cmd = [
            "srun",
            f"--account={self.account}",
            "--time=8:00:00",
            "--mem=0",
            "--nodes=5",
            "--partition=prod",
            "--pty",
            "connectome-manipulator",
            "-vv",
            "manipulate-connectome",
            # TODO: fix to use set probabilities
            "--parallel",
            "--splits", "2",
            "--convert-to-sonata",
            str(config),
            "--output-dir", str(self.output_path)]
        if self.debug:
            print(cmd)
            cmd.remove('--parallel')
            cmd.remove('--nodes=5')
            cmd.remove('--partition=prod')
            
            
        cmd = " ".join(cmd)
        print("Running command: ", cmd)
        return subprocess.run(
            [cmd],
            shell=True,
            check=True
        )

    def output(self):
        return Path(self.output_path) / 'circuit_config.json'

    def complete(self):
        return self.output().exists()
"""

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


class OptimizeRCorrRewiring(luigi.Task):
    pass
