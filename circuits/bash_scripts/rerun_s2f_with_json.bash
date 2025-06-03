unset MODULEPATH
. /gpfs/bbp.cscs.ch/ssd/apps/bsd/pulls/2406/config/modules.sh
module load unstable spykfunc/0.19.0 parquet-converters

CIRC=$1
FROM=$2
TO=$2
TOUCHES=$3

CIRCDIR=$(dirname CIRC)/..
cd $CIRCDIR


# Used unmodified recipe.
salloc  --account=proj148 -N16 -c72 --partition=prod -C nvme --time=24:00:00 srun dplace functionalizer --s2f --circuit-config $CIRC --from $FROM --to $TO --output-dir /gpfs/bbp.cscs.ch/data/scratch/proj148/circuits/20240531/connectome/VISp_neurons__VISp_neurons__chemical_synapse/functional/spykfunc  --output-order post  --recipe /gpfs/bbp.cscs.ch/project/proj148/home/dictus/mouse-synaptic-parameters/data/recipe.json $TOUCHES/*.parquet\
     \
    && srun --account=proj148 --mem=0 --time=1:00:00 parquet2hdf5 /gpfs/bbp.cscs.ch/data/scratch/proj148/circuits/20240531/connectome/VISp_neurons__VISp_neurons__chemical_synapse/functional/spykfunc/circuit.parquet /gpfs/bbp.cscs.ch/data/scratch/proj148/circuits/20240531/sonata/networks/edges/functional/VISp_neurons__VISp_neurons__chemical_synapse/edges.h5 VISp_neurons__VISp_neurons__chemical_synapse
