R_OU = 0.01

def ou(**parameters):
    mean_fs = parameters['depol_mean'] * parameters['fs_ratio']
    return {
        **parameters,
        'depol_std': float(R_OU * parameters['depol_mean']),
        'depol_mean_fs': float(mean_fs),
        'depol_std_fs': float(R_OU * mean_fs)
    }
