R_OU = 0.4

def ou(**parameters):
    return {
        **parameters,
        'depol_std': R_OU * parameters['depol_mean']
    }
