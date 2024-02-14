#!/bin/sh

#SBATCH --job-name="adjcon-%j"
#SBATCH --output="logfiles/adjcon-%j.out"
#SBATCH --time=4:00:00
#SBATCH --partition=prod
#SBATCH --mem=128G
#SBATCH --account=proj82


SCRIPTDIR=$(dirname $BASH_SOURCE[0])

python "$@"
