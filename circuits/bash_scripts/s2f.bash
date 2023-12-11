CIRCUIT_CONFIG=$1
OUTPUT=$2
YAML=$3

echo "RUNNING S2F"
# TODO: pick a module version
module load archive/2023-11 connectome-tools

s2f-recipe -s $YAML -o $OUTPUT $CIRCUIT_CONFIG
