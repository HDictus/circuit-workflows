from circuits.config_writing import create_s2f_calibration_dicts


# TODO: after atlas is merged we can modify it to use a common column-naming function, which we should then use here for the tests
def test_create_s2f_calibration_dicts():
    calib_dict = create_s2f_calibration_dicts('bioname', 'SSp-ll', 'left')
    synconnsample = calib_dict[0]['estimate_syns_con']['sample']
    assert synconnsample['pre'] == "SSp-ll@left-central_column-300.0um"
    assert synconnsample['post'] == "SSp-ll@left-central_column-300.0um"
    assert calib_dict[1]["experimental_syns_con"]["bio_data"] ==\
        "bioname/s2f_data/nsyn_per_connection_20160509_full.tsv"
    for i, step in enumerate(("estimate_bouton_reduction", "estimate_individual_bouton_reduction")):
        assert calib_dict[2 + i][step]["bio_data"] == "bioname/s2f_data/bouton_density_20161102.tsv"
        est_bouton_sample = calib_dict[2+i][step]["sample"]
        assert est_bouton_sample["mask"] == "SSp-ll@left-central_column-300.0um"
        assert est_bouton_sample["target"] == "SSp-ll@left-central_column-300.0um"

    