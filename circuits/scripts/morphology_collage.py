from minicli import command
import matplotlib.pyplot as plt
import neurom as nm
import numpy as np
import bluepysnap as bp
from pathlib import Path
from voxcell.nexus.voxelbrain import Atlas
from voxcell import CellCollection
from neurom import viewer
import blueetl
from scipy.spatial.transform import Rotation
from tqdm import tqdm


def morphology_collage(circuit_config: Path, output_dir: Path="None", nodes: Path=None, npop="VISp_neurons"):
    """Generate a figure showing morphology and laminar structure for
    each mtype in the circuit.
    
    Currently only supports the visual cortex: needs to be expanded on
        for others.
    """

    if str(output_dir) == "None":
        output_dir = circuit_config.parent / 'validations' / 'morphology_collage'
        print(output_dir)
    if not output_dir.exists():
        output_dir.mkdir(parents=True)

    circ = bp.Circuit(circuit_config)
    if nodes is None:
        nodes = circ.nodes['VISp_neurons'].get()
    nodes = CellCollection.load_sonata(nodes).as_dataframe()
    mtypes = nodes.mtype.unique()
    morph_dir = circuit_config.parent.parent / 'morphologies' / "VISp_neurons"

    if 'atlas' in circ.config:
        atlas = Atlas.open(circ.config['atlas'])
    else:
        atlas = Atlas.open(str(circuit_config.parent.parent / '.atlas'))
    layers = {l: atlas.get_region_mask(f"@VISp{l}[ab]?") for l in [1, 2, 3, 4, 5, 6]}
    layered = layers[1].with_data(sum([d.raw * l for l, d in layers.items()]))
    
    index = 345
    extent = layered.indices_to_positions([[0, 0, 0], list(layered.shape)])
    figure_extent=[extent[0, 2], 
                   extent[1, 2], 
                   extent[1, 1], 
                   extent[0, 1]]
    
    minx, maxx = layered.indices_to_positions([[index-1, 0, 0], [index+1, 0, 0]])[:, 0]
    print(nodes.columns)
    COLUMNS = ['morphology', 'x', 'y', 'z']

    neurite_colors = {
        nm.APICAL_DENDRITE: (0, 0, 1), nm.BASAL_DENDRITE: (0, 1, 0), nm.AXON: (1, 0, 0),
        nm.SOMA: (0, 0, 0)
    }
    all_posns = nodes[['x', 'y', 'z']]
    xlim = all_posns.z.min(), all_posns.z.max()
    ylim = all_posns.y.max(), all_posns.y.min()


    def draw_layers(ax):
        ax.imshow(
            layered.raw[index], 
            extent=figure_extent, cmap='gray')
    
    def draw_mtype(mtype, sample_size=10, subplots=None):
    
        nodes_in = nodes.etl.q({"mtype": mtype})
        nodes_in = nodes_in[(nodes_in.x >= minx) & (nodes_in.x < maxx)]
        if len(nodes_in) > sample_size:
            nodes_in = nodes_in.iloc[:sample_size]
        if subplots is None:
            f, ax = plt.subplots(figsize=(10, 10))
            draw_layers(ax)
        else:
            f, ax = subplots
        for morph_path, x, y, z in nodes_in[COLUMNS].values:
            morph = nm.load_morphology(morph_dir / (morph_path + '.asc'))
            for neurite in nm.iter_neurites(morph):
                for sec in neurite.iter_sections():
                    points = sec.points[:, :3] + np.array([[x, y, z]])
                    color = neurite_colors[neurite.type]
                    ax.plot(points[:, 2], points[:, 1], color=color, lw=0.3)
            ax.scatter([z], [y], color='k', s=[morph.soma.radius])
        plt.xlim(*xlim)
        plt.ylim(*ylim)
        plt.title(mtype)
        return f, ax
        
    for mtype in tqdm(mtypes):
        fig, ax = draw_mtype(mtype)
        fig.savefig(output_dir / f"{mtype}.png")
        plt.close(fig)

    fig_all, ax_all = plt.subplots(figsize=(30, 30))
    draw_layers(ax_all)
    for mtype in tqdm(mtypes):
        draw_mtype(mtype, 1, (fig_all, ax_all))
    fig_all.savefig(output_dir / f'ALL.png')

if __name__ == "__main__":
    command(morphology_collage)
