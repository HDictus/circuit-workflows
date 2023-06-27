CIRCUIT_CONFIG=$1
OUTPUT=$2
YAML=$3

echo "RUNNING S2F"
module load unstable connectome-tools

s2f-recipe -s $YAML -o $OUTPUT $CIRCUIT_CONFIG
