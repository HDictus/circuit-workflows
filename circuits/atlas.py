"""Download the atlas and reformat as needed for circuit building and calibration."""
import shutil
from pathlib import Path

import luigi
import numpy as np
import yaml as yml
from kgforge.core import KnowledgeGraphForge
from voxcell import RegionMap, VoxelData
from voxcell.nexus.voxelbrain import Atlas

YMLFILE = Path(__file__).parent / "metadata" / "atlas" / "prod-forge.yml"


ALIASES = {
    "L3_TPC:B": "L3_TPC:C",
    "L23_ChC": "L23_CHC",
    "L4_ChC": "L4_CHC",
    "L5_ChC": "L5_CHC",
    "L6_ChC": "L6_CHC",
    "L1": 1,
    "L2": 2,
    "L3": 3,
    "L4": 4,
    "L5": 5,
    "L6": 6,
    "cAC": "cACint",
}


# TODO: the atlas files have changed: the heirarchy has been renamed


def _basically_zero(entry):
    """
    cell densities which turned out to be extremely low in visual cortex
    and therefore break circuit-building.
    """
    if entry["traits"]["mtype"] == "L23_NGC":
        if entry["traits"]["layer"] == 2:
            return True
    return False


def create_composition(metypedata, target_path):
    composition = []
    for i, row in metypedata.iterrows():
        entry = {}
        name = row["distribution.name"]
        if name.endswith(".nrrd"):
            name = name[:-5]
        if name.startswith("Generic"):
            continue
        filename = "{" + name + "}"
        entry["density"] = f"{filename}"
        mtype = row["annotation"][0]["hasBody"]["label"]
        if "_" not in mtype:
            continue
        etype = row["annotation"][1]["hasBody"]["label"]
        traits = {"layer": mtype.split("_")[0], "mtype": mtype, "etype": etype}
        entry["traits"] = traits
        entry["region"] = row["brainLocation.brainRegion.label"]
        if traits["layer"] == "L23":
            traits["layer"] = "L2"
            entry["region"] = "@.*2$"
            newtraits = dict(**traits)
            newtraits["layer"] = "L3"
            newentry = dict(**entry)
            newentry["traits"] = newtraits
            newentry["region"] = "@.*3$"
            composition.append(newentry)
        composition.append(entry)

    for entry in composition:
        for trait, value in entry["traits"].items():
            entry["traits"][trait] = ALIASES.get(value, value)
    composition = [entry for entry in composition if not _basically_zero(entry)]

    yml.dump({"version": "v2", "neurons": composition}, open(target_path, "w"))


class DownloadAtlas(luigi.Task):

    atlas_path = luigi.Parameter()
    token = luigi.Parameter()

    def run(self):
        endpoint = "https://bbp.epfl.ch/nexus/v1"
        forge = KnowledgeGraphForge(
            str(YMLFILE), token=self.token, endpoint=endpoint, bucket="bbp/atlas"
        )
        atlas_release_id = "https://bbp.epfl.ch/neurosciencegraph/data/4906ab85-694f-469d-962f-c0174e901885"
        atlas_release = forge.retrieve(atlas_release_id)
        resources = forge.search(
            {"atlasRelease": {"@id": atlas_release_id}, "type": "VolumetricDataLayer"},
            limit=10000000,
        )
        forge.download(
            forge.retrieve(atlas_release.parcellationVolume.id),
            "distribution.contentUrl",
            self.atlas_path,
            overwrite=True,
        )
        forge.download(
            forge.retrieve(atlas_release.parcellationOntology.id),
            "distribution.contentUrl",
            self.atlas_path,
            overwrite=True,
        )
        forge.download(
            resources, "distribution.contentUrl", self.atlas_path, overwrite=True
        )
        mets = forge.search(
            {"atlasRelease": {"@id": atlas_release_id}, "type": "METypeDensity"},
            limit=10000000,
        )
        forge.download(mets, "distribution.contentUrl", self.atlas_path, overwrite=True)
        metypes = forge.as_dataframe(mets)

        create_composition(metypes, Path(self.atlas_path) / "composition.yaml")

    def complete(self):
        return (Path(self.atlas_path) / "composition.yaml").exists()


# Be forewarned that nexus changes atlas filenames all the time.
# So we will need to edit this often.
FILENAME_MAPPING = {
    "annotation_ccfv3_l23split.nrrd": "brain_regions.nrrd",
    "mba_hierarchy_v3l23split.json": "hierarchy.json",
    "cell_orientations_ccfv3.nrrd": "orientation.nrrd",
    # This should become unnecessary once the atlas pipeline properly merges direction vectors
    "direction_vectors_isocortex_ccfv3.nrrd": "direction-vectors.nrrd",
    "[PH]layer_1.nrrd": "[PH]1.nrrd",
    "[PH]layer_2.nrrd": "[PH]2.nrrd",
    "[PH]layer_3.nrrd": "[PH]3.nrrd",
    "[PH]layer_4.nrrd": "[PH]4.nrrd",
    "[PH]layer_5.nrrd": "[PH]5.nrrd",
    "[PH]layer_6.nrrd": "[PH]6.nrrd",
}


class MoveFilesToRequiredNames(luigi.Task):
    """Rename atlas files to the names required by circuit-build."""

    atlas_path = luigi.Parameter()
    token = luigi.Parameter()

    def requires(self):
        return self.clone(DownloadAtlas)

    def run(self):
        # TODO: ideally this should use self.input() and self.output()
        atlas_path = Path(self.atlas_path)
        for downloaded_path, required_path in FILENAME_MAPPING.items():
            shutil.move(atlas_path / downloaded_path, atlas_path / required_path)

    def complete(self):
        return all(
            (Path(self.atlas_path) / required_path).exists()
            for required_path in FILENAME_MAPPING.values()
        )


def atlas_hemispheres(atlas_path: Path):
    atlas_path = Path(atlas_path)
    br = VoxelData.load_nrrd(atlas_path / "brain_regions.nrrd")
    both = br.raw > 0
    left = both.copy()
    right = both.copy()
    right[..., : int(left.shape[-1] / 2)] = False
    left[..., int(right.shape[-1] / 2) :] = False
    return left, right


class HemisphereMasks(luigi.Task):

    atlas_path = luigi.Parameter()
    token = luigi.Parameter()

    def requires(self):
        return self.clone(MoveFilesToRequiredNames)

    def output(self):
        path = Path(self.atlas_path)
        return path / "left-hemisphere.nrrd", path / "right-hemisphere.nrrd"

    def complete(self):
        print(path.exists() for path in self.output())
        return all(path.exists() for path in self.output())

    def run(self):
        left, right = atlas_hemispheres(self.atlas_path)
        left_file, right_file = self.output()
        br = VoxelData.load_nrrd(Path(self.atlas_path) / "brain_regions.nrrd")
        br.with_data(np.uint8(left)).save_nrrd(str(left_file))
        br.with_data(np.uint8(right)).save_nrrd(str(right_file))


# Please add your region's layers here, region: regex
LAYERS = {"Isocortex": [f"@.*{l}$" for l in [1, 2, 3, 4, 5, "6a", "6b"]]}


def is_layer(acro):
    if acro[-1] in ("123456"):
        return True
    if acro[-2:] in ("6a", "6b"):
        return True
    return False


def _nonlayer_parent(rmap, id_):
    return rmap.get(id_, "id", with_ascendants=True)[1]


def layerless_regions(atlas_dir: Path):
    atlas_dir = Path(atlas_dir)
    print("write no layers brain regions")
    atlas = Atlas.open(str(atlas_dir))
    br = VoxelData.load_nrrd(atlas_dir / "brain_regions.nrrd")
    rmap = RegionMap.load_json(atlas_dir / "hierarchy.json")
    regions = br.raw.copy()
    for region, regexs in LAYERS.items():
        regids = rmap.find(region, with_descendants=True, attr="acronym")
        for regex in regexs:
            print(regex)
            layer_ids = regids.intersection(
                rmap.find(regex, with_descendants=True, attr="acronym")
            )
            print(layer_ids)
            for id_ in layer_ids:
                parent = _nonlayer_parent(rmap, id_)
                regions[regions == id_] = parent

        ids = np.unique(regions[atlas.get_region_mask(region).raw])
        regs = [rmap.get(id_, "acronym") for id_ in ids if id_ != 0]
        print(*(reg for reg in regs if is_layer(reg)))
        assert not any(is_layer(reg) for reg in regs)
    return regions


class BrainRegionsNoLayers(luigi.Task):

    atlas_path = luigi.Parameter()
    token = luigi.Parameter()

    def requires(self):
        return self.clone(MoveFilesToRequiredNames)

    def output(self):
        return Path(self.atlas_path) / "brain_regions_no_layers.nrrd"

    def complete(self):
        return self.output().exists()

    def run(self):
        regions = layerless_regions(self.atlas_path)
        br = VoxelData.load_nrrd(Path(self.atlas_path) / "brain_regions.nrrd")
        br.with_data(regions).save_nrrd(str(self.output()))

    def complete(self):
        return self.output().exists()


def central_column_mask(
    hemisphere_mask: VoxelData, direction_vectors: VoxelData, radius: float
) -> np.array:
    voxel_positions = hemisphere_mask.indices_to_positions(
        np.transpose(np.nonzero(hemisphere_mask.raw))
    )
    center = np.mean(voxel_positions, axis=0)
    central_direction = direction_vectors.raw[
        tuple(direction_vectors.positions_to_indices(center))
    ]
    displacement_from_center = voxel_positions - center
    parallel_component = (
        np.dot(displacement_from_center, central_direction)[:, np.newaxis]
        * central_direction[np.newaxis, :]
    )
    perpendicular_component = displacement_from_center - parallel_component
    in_column = voxel_positions[
        np.linalg.norm(perpendicular_component, axis=1) <= radius
    ]
    column_mask = np.zeros_like(hemisphere_mask.raw)
    column_mask[
        tuple(hemisphere_mask.positions_to_indices(in_column).transpose())
    ] = True
    return column_mask


DEFAULT_COLUMN_REGIONS = ["VISp", "SSp-ll", "@VPL|RT"]

DEFAULT_COLUMN_RADII = [300.0, 500.0]


class CentralColumnMasks(luigi.Task):

    atlas_path = luigi.Parameter()
    token = luigi.Parameter()
    regions = luigi.ListParameter(default=DEFAULT_COLUMN_REGIONS)
    radii = luigi.ListParameter(default=DEFAULT_COLUMN_RADII)

    def requires(self):
        return self.clone(HemisphereMasks)

    def _iter_columns(self):
        for region in self.regions:
            for radius in self.radii:
                for hemisphere in ["left", "right"]:
                    yield region, radius, hemisphere

    def output(self):
        return [
            Path(self.atlas_path) / f"{region}@{hemisphere}-central_column-{radius}um.nrrd"
            for region, radius, hemisphere in self._iter_columns()
        ]

    def complete(self):
        return all(Path(path).exists() for path in self.output())

    def run(self):
        atlas = Atlas.open(self.atlas_path)
        direction_vectors = atlas.load_data("direction-vectors")
        for filename, (region, radius, hemisphere) in zip(
            self.output(), self._iter_columns()
        ):
            region_mask = atlas.get_region_mask(region)
            hemisphere_mask = region_mask.with_data(
                np.logical_and(
                    region_mask.raw, atlas.load_data(f"{hemisphere}-hemisphere").raw
                )
            )
            column_mask = central_column_mask(
                hemisphere_mask, direction_vectors, radius
            )
            hemisphere_mask.with_data(np.uint8(column_mask)).save_nrrd(filename)


class CompleteAtlas(luigi.Task):

    atlas_path = luigi.Parameter()
    token = luigi.Parameter()

    def requires(self):
        return (
            self.clone(DownloadAtlas),
            self.clone(MoveFilesToRequiredNames),
            self.clone(BrainRegionsNoLayers),
            self.clone(CentralColumnMasks),
        )

    def run(self):
        return

    def complete(self):
        return all(r.complete() for r in self.requires())
