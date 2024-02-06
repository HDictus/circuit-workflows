import luigi
from importlib import resources
from pathlib import Path
from circuits.simulation_analysis import synapses_per_connection, pathway_edges, all_mtypes
import subprocess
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
    recipe_path = luigi.Parameter()
    pathways = luigi.ListParameter()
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
        mtypes = all_mtypes(self.circuit_config_path)
        config_base['manip'] = {
            "name": "RewireBasedOnResponseCorrelation",
            'fcts': [self._create_pathway_models(pre, post)
                     for pre, post in tqdm.tqdm(self.pathways)]}
        self.output().write_text(json.dumps(config_base))

    @property
    def recipe(self):
        return fz_td_recipe.Recipe(self.recipe_path)

    @lazy
    def _circuit_model(self):
        return bluebrain_models.BBPCircuit(self.circuit_config_path)

    def _connections(self, pre, post):
        # This functionaility is repeated over and over
        #   best to have it in one place only : i.e. bluebrain_models
        #   only in this case we have to specify an edgepop, which bb-models doesn't support
        #   so we'd need a PR to make nconns public, easy to use, and also to support specifying an edge pop
        conns = bp.Circuit(self.circuit_config_path).edges[self.edge_pop].pathway_edges(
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
        syn_per_conn = self._connections(pre, post)
        rcorr = pd.read_feather(mtype_rcorr_file).set_index(
            ['@source_node', '@target_node'])
        appositions_by_pair = rcorr['n_appositions']
        nsyn_cumulative_density = cd_by_group(syn_per_conn, appositions_by_pair)

        nconn_by_num_appositions = syn_per_conn.groupby(appositions_by_pair).count()

        # put pconn_by_n_appositions and nsyn_distr functionality in connectome_manipulator
        # and import it here.
        
        pathway_nconn = len(syn_per_conn)
        out = {
            "source": "conn_correlation",
            "syn_class": None,
            "sel_src": {"mtype": pre},
            "sel_dest": {"mtype": post},
            "pre_mtype": pre, # TODO: remove
            "post_mtype": post,
            'model_config': {
                "prob_model": {
                    "model": "RcorrStructuralConnProb",
                    "constraints": f"{mtype_rcorr_file}",
                    "pconn_by_n_appositions": [
                        [int(n) for n in nconn_by_num_appositions.index],
                        [int(n) for n in nconn_by_num_appositions.values/nconn_by_num_appositions.sum()]
                    ]
                },
                "nsynconn_model": {
                    "model": "RcorrStructuralNsyn",
                    "constraints": f"{mtype_rcorr_file}",
                    "nsyn_distr": {
                        napp: {nsyn: [float(interval.left), float(interval.right)]
                               for nsyn, interval in series.items()}
                        for napp, series in nsyn_cumulative_density.items()
                    }
                },
                "props_model": {
                    "model": "ResponseCorrelationConductance",
                    "response_correlation": f"{mtype_rcorr_file}",
                },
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

class RewireBasedOnRCorr(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    response_correlation = luigi.Parameter()
    recipe_path = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter()
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(WriteManipulatorConfig)

    def run(self):
        config = self.requires().output()
        cmd = " ".join([
            "srun",
            f"--account={self.account}",
            "--time=3:00:00",
            "--mem=0",
            "--pty",
            "connectome-manipulator",
            "-vv",
            "manipulate-connectome",
            "--parallel",
            # TODO: fix to use set probabilities
            "--splits", "72",
            str(config),
            "--output-dir", str(self.output_path)])
        print("Running command: ", cmd)
        return subprocess.run(
            [cmd],
            shell=True,
            check=True
        )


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
    response_correlation = luigi.Parameter()
    recipe_path = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter()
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
    response_correlation = luigi.Parameter()
    recipe_path = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter()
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
    response_correlation = luigi.Parameter()
    recipe_path = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter()
    account=luigi.Parameter(default='proj148')

    def run(self):
        #TODO: conductance
        pass


class VerifyRewired(luigi.Task):


    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    response_correlation = luigi.Parameter()
    recipe_path = luigi.Parameter()
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter()
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(VerifyRewiredConn), self.clone(VerifyRewiredNsyn)



class ValidateRcorrRewiring(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    response_correlation = luigi.Parameter()
    recipe_path = luigi.Parameter()
    output_path = luigi.Parameter()
    rewiring_parameters = luigi.DictParameter()
    account=luigi.Parameter(default='proj148')

    def hash_parameters(self, parameters):
        return "_".join(["{key}:{value}"] for key, value in parameters.items())

    def add_parameters_to_output_path(self):
        return Path(self.output_path) / self.hash_parameters(self.rewiring_parameters)

    def requires(self):
        return self.clone(
            RewireBasedOnRCorr,
            **self.rewiring_parameters,
            output_path=self.output().parent
        )

    def input(self):
        return self.requires().output()

    def output(self):
        return self.add_parameters_to_output_path() / "validation_report"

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
