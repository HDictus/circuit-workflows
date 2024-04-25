import luigi
import numpy as np
import yaml
import json
import tempfile
import bluepysnap as bp
import subprocess
from pathlib import Path
from circuits import post_process, build
import pkg_resources
import pandas as pd
from scipy.signal import decimate
from voxcell import VoxelData
from voxcell import CellCollection
from voxcell.nexus.voxelbrain import Atlas
from circuits.config_writing import edge_pop_name, node_pop_name
import projectionizer
from connectome_manipulator.connectome_manipulation.converters import parquet_to_sonata, create_parquet_metadata
from projectionizer import fiber_simulation, step_3_write

BASH_SCRIPTS = Path(__file__).parent / "bash_scripts"
PROJECTIONIZER_SCRIPT = BASH_SCRIPTS / "projectionizer.sbatch"
PARQUET2SONATA = BASH_SCRIPTS / 'parquet2sonata.sbatch'
CONCAT_SCRIPT = BASH_SCRIPTS / 'concat_core_shell.py'

# TODO: the way I have done this is all wrong.
# I've taken a way I decided to do things in the moment and simply transplanted it.
# I should have designed a generalizable way of doing things upfront.
# I don't feel like I have the time or patience for it now.
# good to do after the summer?

def get_core_shell_neurons(circuit):
    """Get the number of neurons in the core and shell of LGd.

    In the future this will use the actual number of TC cells in those regions
    of the circuit (if connecting built regions), or the TC cell density in the atlas.
    Until these are available, it is hard-coded
    """
    # values rounded to the nearest 100
    # from /gpfs/bbp.cscs.ch/project/proj82/circuits/Thalamus/20220125/CircuitConfig
    return 18500, 6000

# TODO: seems worthwhile to make a few tests for this one
def task_to_cmd(task, kwargs, module_str):
    cmd = ['luigi', '--module', module_str, task.__name__,
           '--local-scheduler', '--workers=8']
    for key, value in kwargs.items():
        cmd.append(f"--{key.replace('_', '-')}")
        if isinstance(value, list):
            cmd.append(json.dumps(value)# '\'["' + '",'.join(value) + ']\''
            )
        else:
            cmd.append(str(value))
    return cmd


def srun_task(task, kwargs, module_str, slurm_cmd):
    cmd = slurm_cmd + task_to_cmd(task, kwargs, 'projectionizer.fiber_simulation')
    print("We're going to run a luigi task on another node through srun.")
    print("This may cause some unexpected output")
    print("Command:", *cmd)
    print("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!\n\n\n\n\n\n")
    subprocess.run(cmd, check=True)
    print("\n\n\n\n\n\n!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!")
    print("the above output was for a sub-workflow on another node\n\n\n\n")


def extract_relative_synapse_density(image, layer_boundaries):

    return


class DownloadFlatmap(luigi.Task):

    circuit_dir = luigi.Parameter()

    @property
    def atlas_dir(self):
        # TODO: there should be a single source of truth for this default
        return Path(self.circuit_dir) / '.atlas'

    def output(self):
        return self.atlas_dir / 'mouse_isocortex_enhanced' / 'flatmap_both_downsampled.nrrd'

    def run(self):
        subprocess.run(['wget', 'https://zenodo.org/records/8316357/files/mouse_isocortex_enhanced.zip'], cwd=self.atlas_dir, check=True)
        subprocess.run(['unzip', 'mouse_isocortex_enhanced.zip'], cwd=self.atlas_dir, check=True)
        flatmap = VoxelData.load_nrrd(self.atlas_dir / 'mouse_isocortex_enhanced' / 'flatmap_both.nrrd')
        print("Downsampling the flatmap to 25um...")
        vd_25um = VoxelData.load_nrrd(self.atlas_dir / 'brain_regions.nrrd')
        shape_25um = vd_25um.shape
        voxel_positions = vd_25um.indices_to_positions(np.transpose(np.nonzero(np.ones(shape_25um))))
        voxel_values = flatmap.lookup(voxel_positions)
        vd_25um.with_data(voxel_values.reshape(shape_25um + (2,))).save_nrrd(self.output())


    def complete(self):
        return self.output().exists()


class ProjectionFibers(luigi.Task):

    atlas_dir = luigi.Parameter()
    hemisphere = luigi.Parameter()
    fibers_path = luigi.Parameter()
    target_region = luigi.Parameter()
    num_fibers = luigi.Parameter()

    def output(self):
        return Path(self.fibers_path)

    def complete(self):
        return self.output().exists()

    def run(self):
        atlas = Atlas.open(self.atlas_dir)
        phy = atlas.load_data('[PH]y')
        dvs = atlas.load_data('direction-vectors')
        region = atlas.get_region_mask(self.target_region)
        halfwidth = region.shape[2] // 2
        if self.hemisphere == 'right':
            region.raw[:, :, :halfwidth] = False
        else:
            assert self.hemisphere == 'left'
            region.raw[:, :, halfwidth:] = False
        l4 = atlas.get_region_mask("@.*4$")
        l4_region = np.logical_and(region.raw, l4.raw)
        voxels = np.transpose(np.nonzero(l4_region))
        chosen = np.random.choice(range(len(voxels)), size=self.num_fibers)
        chosen_positions = phy.indices_to_positions(voxels[chosen])
        original_positions = chosen_positions.copy()
        chosen_directions = dvs.lookup(chosen_positions)
        distance = (phy.lookup(chosen_positions) + 1000)
        chosen_positions -= distance[:, np.newaxis] * chosen_directions
        fibers = pd.DataFrame(
            np.concatenate([chosen_positions, chosen_directions], axis=1),
            columns=list('xyzuvw'))
        fibers[['l4x', 'l4y', 'l4z']] = original_positions
        fibers.to_csv(self.output())


class WriteProjectionConfig(luigi.Task):

    circuit_config_path = luigi.Parameter()
    projection_dir = luigi.Parameter()
    fibers_path = luigi.Parameter()
    num_fibers = luigi.Parameter()
    synapse_density_json = luigi.Parameter()
    n_total_chunks = luigi.Parameter(default=200)
    oversampling = luigi.FloatParameter(default=1.1)
    sigma = luigi.FloatParameter(default=240)
    source_region = luigi.Parameter(default='LGd')
    target_region = luigi.Parameter(default='VISp')

    def requires(self):
        Path(self.projection_dir).mkdir(exist_ok=True)
        c = bp.Circuit(self.circuit_config_path)
        hemis = c.nodes[node_pop_name(self.target_region)].get(properties=['hemisphere'])['hemisphere'].unique()
        assert len(hemis) == 1
        return (
            self.clone(ProjectionFibers,
                       atlas_dir=self.atlas_dir,
                       hemisphere=hemis[0]),
        )

    @property
    def atlas_dir(self):
        return json.loads(Path(self.circuit_config_path).read_text())['atlas']

    def input(self):
        return self.requires[0].output()

    def output(self):
        return Path(self.projection_dir) / 'config.yaml'

    def run(self):
        if not ((self.source_region, self.target_region) == ("LGd", "VISp")):
            # TODO:
            raise NotImplementedError("TODO")

        circuit_dir = Path(self.circuit_config_path).parent.parent
        config_path = self.output()
        regions = [self.target_region]
        circuit_config = json.loads(Path(self.circuit_config_path).read_text())
        base_dir = Path(self.circuit_config_path).parent / circuit_config["manifest"]["$BASE_DIR"]
        spatial_index = circuit_config['networks']['nodes'][0]['populations'][
            node_pop_name(self.target_region)]['spatial_segment_index_dir'].replace('$BASE_DIR', str(base_dir.resolve()))

        common = {
            'circuit_config': str(self.circuit_config_path),
            'layers': ['6', '5', '4', '3', '2', '1'],
            'regions': regions,
            'n_total_chunks': self.n_total_chunks,
            "atlas_path": self.atlas_dir,
            "projectionizer_version": "3.0.0.dev0",
            'oversampling': self.oversampling,
            'segment_index_path': spatial_index,
            "target_population": node_pop_name(self.target_region)
        }
        common['fiber_locations_path'] = str(self.fibers_path)
        common['physiology_path'] = pkg_resources.resource_filename(
            'circuits', 'projections_recipes/lgd-visp-synaptic-physiology.xml')
        config = {
            'CommonParams': common,
            'ClosestFibersPerVoxel': {'closest_count': 100},
            'ChooseConnectionsToKeep': {'cutoff_var': 1},
            'FiberAssignment': {'sigma': self.sigma, 'candidate_method': 'lgd-to-visp'},
            'SynapseDensity': {
                'density_params':
                json.loads(Path(self.synapse_density_json).read_text())},
            # "WriteSonata": {"target_population": node_pop_name(self.target_region)},

        }
        with open(config_path, 'w') as out:
            yaml.dump(config, out)


class ProjectionConnectome(luigi.Task):

    circuit_config_path = luigi.Parameter()
    projection_dir = luigi.Parameter()
    fibers_path = luigi.Parameter()
    num_fibers = luigi.Parameter()
    synapse_density_json = luigi.Parameter()
    oversampling = luigi.FloatParameter(default=1.1)
    sigma = luigi.FloatParameter(default=240)
    n_total_chunks = luigi.Parameter(default=200)
    source_region = luigi.Parameter(default='LGd')
    target_region = luigi.Parameter(default='VISp')
    account = luigi.Parameter(default='proj148')

    def requires(self):
        return (
            self.clone(WriteProjectionConfig)
        )

    def input(self):
        return self.requires().output()

    def run(self):
        print("Not complete?")
        print(*((out, out.exists()) for out in self.output()))
        if self.complete():
            raise Exception("wtf?")
        projection_config = self.input()
        cmd = ["sbatch", f"--account={self.account}",
               "--output", str(projection_config.parent / 'slurm-%j.out'),
               str(PROJECTIONIZER_SCRIPT.resolve()),
               str(projection_config.resolve()),
               str((Path(self.projection_dir) / 'projections').resolve())]
        print("Running:")
        print(*cmd)
        subprocess.run(
            " ".join(cmd),
            shell=True,
            check=True
        )
        ccpath = Path(self.circuit_config_path)
        full_circ_config = json.loads(ccpath.read_text())
        proj_circ_config = {
            'version': 2,
            'manifest': {'$BASE_DIR': str(ccpath.parent.parent)},
            "node_sets_file": full_circ_config['node_sets_file'],
            'networks': {
                'nodes': [
                    full_circ_config['networks']['nodes'][0],
                    {'nodes_file': str(self.output()[0]),
                     'populations': {'projections': {'type': 'virtual'}}}
                    ],
                'edges': [
                    {'edges_file': str(self.output()[1]),
                     'populations': {'projections': {'type': 'chemical'}}}
                ]
            },
            'atlas': str(Path(self.circuit_config_path).parent.parent / '.atlas')
        }
        self.output()[2].write_text(json.dumps(proj_circ_config))

    def output(self):
        projection_path = Path(self.input()).parent
        nodes = Path(projection_path) / 'projections' / 'projections-nodes.h5'
        edges = Path(projection_path) / 'projections' / 'projections-edges.h5'
        config = Path(projection_path) / 'circuit_config.json'
        return nodes, edges, config

    def complete(self):
        return all(out.exists() for out in self.output())


class ConcatShellCore(luigi.Task):
    circuit_config_path = luigi.Parameter()
    projections_dir = luigi.Parameter()
    oversampling = luigi.FloatParameter(default=1.1)
    sigma = luigi.FloatParameter(default=240)
    source_region = luigi.Parameter(default='LGd')
    target_region = luigi.Parameter(default='VISp')
    account = luigi.Parameter(default='proj148')
    structural = luigi.BoolParameter(default=False)

    @property
    def shell_fibers(self):
        return Path(self.projections_dir) / 'shell-fibers.csv'

    @property
    def core_fibers(self):
        return Path(self.projections_dir) / 'core-fibers.csv'

    @property
    def projection_dir(self):
        projd = Path(self.projections_dir)
        if self.structural:
            projd = projd / 'structural'
        projd.mkdir(exist_ok=True)
        return projd / f'os_{self.oversampling}_sig_{self.sigma}'

    def requires(self):
        num_core, num_shell = get_core_shell_neurons('')

        if self.structural:
            projdir = self.projection_dir / 'structural'
        else:
            projdir = self.projection_dir
        projdir.mkdir(exist_ok=True, parents=True)
        if self.structural:
            core_dens = pkg_resources.resource_filename(
                    'circuits', 'projections_recipes/LGd-co__VISp__touch_density.json')
            shell_dens = pkg_resources.resource_filename(
                    'circuits', 'projections_recipes/LGd-sh__VISp__touch_density.json')
            nchunks = 2000
        else:
            core_dens = pkg_resources.resource_filename(
                    'circuits', 'projections_recipes/LGd-co__VISp__synapse_density.json')
            shell_dens = pkg_resources.resource_filename(
                    'circuits', 'projections_recipes/LGd-sh__VISp__synapse_density.json')
            nchunks = 200

        two = (
            self.clone(
                ProjectionConnectome,
                circuit_config_path=self.circuit_config_path,
                projection_dir=projdir / 'core',
                fibers_path=self.core_fibers,
                num_fibers=num_core,
                n_total_chunks=nchunks,
                synapse_density_json=core_dens),
            self.clone(
                ProjectionConnectome,
                circuit_config_path=self.circuit_config_path,
                projection_dir=projdir / 'shell',
                fibers_path=self.shell_fibers,
                num_fibers=num_shell,
                n_total_chunks=nchunks,
                synapse_density_json=shell_dens)
        )
        print("Are reqs complete??")
        print(two[0].complete(), two[1].complete())
        return two

    def run(self):
        # TODO: offload parquet/file creation to a script (can be a general purpose one)
        #   that can be srun
        
        nodes, edges, circ_conf = self.output()
        core, shell = (r.output()[2] for r in self.requires())
        parq = self.projection_dir / 'parquet'

        
        subprocess.run([f"srun --account={self.account} --mem=0 --time=1:00:00 python {str(CONCAT_SCRIPT)} {core} {shell} {self.shell_fibers} {self.core_fibers} {nodes} {parq}"],
                       check=True,
                       shell=True)
        
        subprocess.run([f"srun --account={self.account} --mem=0 --time=1:00:00  parquet2hdf5 {parq} {edges} LGd_neurons__VISp_neurons__chemical_synapse"],
                       check=True,
                       shell=True)

        config = json.loads(core.read_text())

        net_nodes = config['networks']['nodes'][1]
        net_nodes['nodes_file'] = str(nodes)
        net_nodes['populations']['LGd_neurons'] = net_nodes['populations'].pop('projections') 

        net_edges = config['networks']['edges'][0]
        net_edges['edges_file'] = str(edges)
        net_edges['populations']['LGd_neurons__VISp_neurons__chemical_synapse'] = net_edges['populations'].pop('projections')

        circ_conf.write_text(json.dumps(config, indent=4))
 
    def output(self):
        return self.projection_dir / 'nodes.h5', self.projection_dir / 'edges.h5', self.projection_dir / 'circuit_config.json'


def concat_shell_core(core, shell, shell_fibers, core_fibers, nodes, parq: Path):
    shell_circ = bp.Circuit(shell)
    core_circ = bp.Circuit(core)
    shell_fibers = pd.read_csv(shell_fibers)
    core_fibers = pd.read_csv(core_fibers)
    
    shell_nodes = shell_circ.nodes['projections'].get()
    shell_nodes[['l4x', 'l4y', 'l4z']] = shell_fibers[['l4x', 'l4y', 'l4z']]
    shell_nodes['region'] = 'LGd-sh'

    core_nodes = core_circ.nodes['projections'].get()
    core_nodes[['l4x', 'l4y', 'l4z']] = core_fibers[['l4x', 'l4y', 'l4z']]
    core_nodes['region'] = 'LGd-co'

    sh_epop = shell_circ.edges['projections']
    shell_edges = sh_epop.get(sh_epop.ids(), properties=sh_epop.property_names)
    print("shell loaded")

    co_epop = core_circ.edges['projections']
    core_edges = co_epop.get(co_epop.ids(), properties=co_epop.property_names)
    print("core loaded")

    core_nodes.index += len(shell_nodes)
    core_edges['@source_node'] += len(shell_nodes)

    LGd_nodes = pd.concat([shell_nodes, core_nodes])
    #LGd_edges = pd.concat([shell_edges, core_edges]).sort_values('@target_node')

    LGd_nodes.index += 1
    cc = CellCollection.from_dataframe(LGd_nodes)
    cc.population_name = 'LGd_neurons'
    cc.save_sonata(nodes)


    if "edge_type_id" not in LGd_nodes.columns:
        LGd_nodes['edge_type_id'] = 0

    if parq.exists():
        import shutil
        shutil.rmtree(parq)
    parq.mkdir()
    core_edges.assign(edge_type_id= 0).rename(columns={
        '@source_node': 'source_node_id',
        '@target_node': 'target_node_id',
    }).to_parquet(parq / 'core.parquet')
    shell_edges.assign(edge_type_id= 0).rename(columns={
        '@source_node': 'source_node_id',
        '@target_node': 'target_node_id',
    }).to_parquet(parq / 'shell.parquet')

    create_parquet_metadata(
        parq,
        (pd.Series(range(len(LGd_nodes)), name='LGd_neurons'),
         pd.Series(co_epop.target.ids(), name=co_epop.target.name)))


class ProjectionParameterScan(luigi.Task):
    circuit_config_path = luigi.Parameter()
    source_region = luigi.Parameter(default='LGd')
    target_region = luigi.Parameter(default='VISp')
    account = luigi.Parameter(default='proj148')
    values = luigi.ListParameter(
        default=[
            {'oversampling': os, 'sigma': sigma}
            for os in
                [1.5, 2, 2.5, 3, 3.5, 4, 5, 6, 7, 8, 9, 10, 16] #[1, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.9, 2]
            for sigma in
                [10, 60, 120, 180, 200, 220, 230, 240] #[60, 90, 120, 180, 240]
        ])

    def requires(self):
        projdir = Path(self.circuit_config_path).parent.parent / 'projections'
        projdir.mkdir(exist_ok=True)
        for values in self.values:
            yield self.clone(
                ConcatShellCore,
                projections_dir=projdir / edge_pop_name(self.source_region, self.target_region),
                oversampling=values['oversampling'],
                sigma=values['sigma'])


class StructuralProjection(luigi.Task):
    circuit_config_path = luigi.Parameter()
    source_region = luigi.Parameter(default='LGd')
    target_region = luigi.Parameter(default='VISp')
    sigma = luigi.FloatParameter()
    account = luigi.Parameter(default='proj148')

    def requires(self):
        projdir = Path(self.circuit_config_path).parent.parent / 'projections'
        projdir.mkdir(exist_ok=True)
        yield self.clone(
            ConcatShellCore,
            structural=True,
            projections_dir=projdir / edge_pop_name(self.source_region, self.target_region),
            oversampling=1.0)



# when we use projections to connect different regions
# this will not be necessary. How to handle this?
class AddNodeProperties(luigi.Task):

    circuit_dir = luigi.Parameter()
    source_region = luigi.Parameter()
    target_region = luigi.Parameter()
    projection_dir = luigi.Parameter()

    def requires(self):
        return self.clone(ProjectionConnectome)

    def run(self):
        from shutil import copy
        from voxcell import CellCollection
        properties = {'region': self.source_region}
        nodes_path = Path(self.projection_dir / 'projections' / "projections-nodes.h5")

        coll = CellCollection.load_sonata(nodes_path)
        backup_path, nodes_path = self.output()

        coll.save_sonata(backup_path)

        to_remove = ['etype', 'mtype', 'morphology']

        coll = CellCollection.from_dataframe(
            coll.as_dataframe().drop(columns=to_remove))
        coll.population_name = "projections"

        print("adding", properties, "to", nodes_path)
        coll.add_properties(properties, overwrite=True)
        coll.save_sonata(nodes_path)

    def output(self):
        return Path(str(self.input()[0]) + '.bak'), Path(self.input()[0])

    def complete(self):
        backup, nodes = self.output()
        return backup.exists() and (
            nodes.stat().st_mtime >
            backup.stat().st_mtime
            )
