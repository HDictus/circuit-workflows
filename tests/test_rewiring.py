import pandas as pd
import numpy as np
from circuits import rewire_connections as test_module



def test_cd_by_group():
    index = [(i, j) for i in range(4) for j in range(4)]
    napp_series = pd.Series(
            [0, 2, 2, 2,
             4, 0, 2, 2,
             4, 4, 0, 2,
             4, 4, 4, 0],
        index=index,
        name='n_appositions')
    nsyn_series = pd.Series(
            [0, 1, 2, 2,
             2, 0, 1, 1,
             3, 3, 0, 1,
             2, 3, 3, 0],
        index=index,
        name='n_synapses')

    grouped_cd = test_module.cd_by_group(
        nsyn_series, napp_series)
    expected = {
        0: pd.Series({0: pd.Interval(0., 1.)}),
        2: pd.Series({1: pd.Interval(0, 4/6),
                      2: pd.Interval(4/6, 1)}),
        4: pd.Series({2: pd.Interval(0, 2/6),
                      3: pd.Interval(2/6, 1)})
    }

    assert list(grouped_cd.keys()) == [0, 2, 4]
    for napp, expected_series in expected.items():
        print(napp)
        print(grouped_cd[napp])
        pd.testing.assert_series_equal(
            expected_series,
            grouped_cd[napp])
            
    
        
