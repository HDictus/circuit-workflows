ATLAS_PATH=$1
NEXUS_TOKEN=$2

luigi --local-scheduler --module circuits.atlas CompleteAtlas --atlas-path=$ATLAS_PATH --token=$NEXUS_TOKEN
