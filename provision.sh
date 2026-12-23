#!/usr/bin/env bash
set -e

# Config variables.
CACHE_FILE='sa_id.cache'
TOPIC_OPTS='--if-not-exists'
#TOPIC_OPTS+=' --config retention.ms=1209600000'

# Global Confluent Kafka variables.
RESOURCE=''
ACCOUNTS=()
PERMS=()
KAFKA_ENV=''

declare -A SA_ID_MAP

# ############## #
# MISC FUNCTIONS #
# ############## #

rndwait() {
    sleep $((RANDOM % 3 + 1))
    return 0
}

parse_infiles() {
    sed -E '/^\s*$/d; /^\s*#.*/d' "${FILES[@]}"
}

build-sa-cache-file() {
    confluent iam service-account list -o json \
	| jq -r '.[] | .name, .id' \
	| awk '(NR % 2) > 0 { hold = $0; next } (NR % 2) == 0 { print hold, $0 }' \
	>"$1"
}

# ############## #
# TOPIC CREATION #
# ############## #

create-topic() {
    local default_parts parts

    if [[ $1 =~ \.$ ]]; then
	default_parts=0
    elif [[ $1 =~ (dlq|deadletter|retry) ]]; then
	default_parts=1
    else
	default_parts=3
    fi

    if [[ ! $FLAGS =~ default-partitions? ]]; then
	read -p "Create topic $1 with partition count [${default_parts}]: " parts
    fi

    if [[ $parts =~ ^[1-9][0-9]*$ ]]; then
	confluent kafka topic create $TOPIC_OPTS \
		  --partitions $parts \
		  "$1"
    elif [[ -z $parts ]] && ((default_parts > 0)); then
	confluent kafka topic create $TOPIC_OPTS \
		  --partitions $default_parts \
		  "$1"
    fi
}

run-topics() {
    local count topic

    echo "### CREATING TOPICS ###"
    for topic in $(awk '{ print $2 }' <(parse_infiles) | sort -u); do
	create-topic "$topic"
    done
    rndwait
    echo
}

# ######################## #
# SERVICE ACCOUNT CREATION #
# ######################## #

writeP() {
    [[ $1 =~ \.pdr$ ]] || [[ $2 =~ write ]]
}

readP() {
    [[ $1 =~ \.csr$ ]] || [[ $2 =~ read ]]
}

# Create generic ACLs for the service account, depending on whether
# it'll read or write to topics.
create-generic-acls() {
    if writeP $2 $3; then
	confluent kafka acl create \
		  --service-account "$1" \
		  --allow --operations write \
		  --transactional-id '*'
    fi
    if readP $2 $3; then
	confluent kafka acl create \
		  --service-account "$1" \
		  --allow --operations describe,read \
		  --prefix --consumer-group 'consumer-'
    fi
}

create-sa-id() {
    local acc_name perms sa_id
    acc_name=$1
    perms=$2

    # First try, mem cache.
    sa_id=${SA_ID_MAP[$acc_name]}
    # Second try, on-disk cache.
    if [[ -z $sa_id ]]; then
	sa_id=$(awk -v user=$acc_name '$1 == user { print $2 }' "$CACHE_FILE" | head -n1)
    fi
    # Otherwise create the account.
    if [[ -z $sa_id ]]; then
	sa_id=$(confluent iam service-account create -o json $acc_name --description "" | jq -r '.id')
	create-generic-acls "$sa_id" $acc_name $perms
	SA_ID_MAP[$sa_id]+=NEW,ACL,

	echo "$acc_name $sa_id" >>"$CACHE_FILE"
    fi

    if [[ $FLAGS =~ force-acls? ]] && [[ ! ${SA_ID_MAP[$sa_id]} =~ ACL, ]]; then
	create-generic-acls "$sa_id" $acc_name $perms
	SA_ID_MAP[$sa_id]+=ACL,
    fi

    SA_ID_MAP[$acc_name]="$sa_id"
}

# ################ #
# API KEY CREATION #
# ################ #

sa_output=()
sa_json=()
create-api-key() {
    local acc_name sa_id description create_d key
    acc_name=$1
    sa_id="$2"
    description="$3"

    if [[ ! ${SA_ID_MAP[$sa_id]} =~ KEY, ]]; then
	if [[ $FLAGS =~ force-api-?keys? ]]; then
	    create_d=YES
	else
	    read -p "$acc_name / $sa_id - Create new API key? [y/N]: " create_d
	fi
	if [[ $create_d =~ ^[yY](es|ES)?$ ]]; then
	    key=$(confluent api-key create -o json --service-account "$sa_id" --resource "$RESOURCE" --description "$description")
	    sa_json+=( "$(jq --arg desc "$description" '. += {"kv_name_api_key": $desc, "kv_name_api_secret": "\($desc)-secret"}' <<< $key)" )

	    sa_output+=("SA: $acc_name")
	    sa_output+=("Description: $description")
	    sa_output+=("U: $(jq -r '.api_key' <<< $key)")
	    sa_output+=("P: $(jq -r '.api_secret' <<< $key)")
	    sa_output+=("")

	    SA_ID_MAP[$sa_id]+=KEY,
	else
	    SA_ID_MAP[$sa_id]+=NOKEY,
	fi
    fi
}

# ###################### #
# ACCOUNT & ACL CREATION #
# ###################### #

resolve-environment() {
    local kenv

    if [[ -z $KAFKA_ENV ]] && [[ $1 =~ %ENV% ]]; then
	read -p "Replace %ENV% with: " kenv
	KAFKA_ENV="$kenv"
    fi
}

# Create accounts and API keys, store API key credentials for later retrieval.
create-accounts() {
    local line acc_name desc sa_id key

    for line in "${ACCOUNTS[@]}"; do
	# Each line is: account  topic  perm(s)  description
	set -- $line

	# Replace %ENV% placeholder in account name and description.
	resolve-environment $1
	acc_name="${1/\%ENV\%/$KAFKA_ENV}"
	desc="${4/\%ENV\%/$KAFKA_ENV}"
	# Get/create service account.
	create-sa-id $acc_name $3
	sa_id=${SA_ID_MAP[$acc_name]}
	# Create API key and store creds.
	create-api-key $acc_name "$sa_id" "$desc"

	# Prepare the list for the next stage: ACLs.
	PERMS+=("$sa_id $2 $3")
	if [[ ${SA_ID_MAP[$sa_id]} =~ (^|,)(NEW|ACL|KEY), ]]; then
	    rndwait
	fi
    done
}

# Create ACLs for the topics according to the perm(s) field.
create-acls() {
    local line flags

    for line in "${PERMS[@]}"; do
	# Each line is: service-account-id  topic  perm(s)
	set -- $line

	flags="--service-account $1 "
	flags+="--allow --operations $3 "
	if [[ $2 =~ \.$ ]]; then
	    flags+="--prefix "
	fi
	flags+="--topic $2 "

	confluent kafka acl create $flags >&2
	rndwait
    done
}

print-api-keys() {
    local line
    
    echo ------------------------------------------------------------------------
    for line in "${sa_output[@]}"; do
	echo $line
    done

    echo ------------------------------------------------------------------------
    for line in "${sa_json[@]}"; do
	echo $line
    done
}

run-accounts() {
    mapfile ACCOUNTS < <(parse_infiles)

    if [[ ! $FLAGS =~ skip-(sa|accounts?) ]]; then
	echo "### CREATING SERVICE ACCOUNTS ###"
	create-accounts; echo
    fi

    if [[ ! $FLAGS =~ skip-acls? ]]; then
	echo "### CREATING KAFKA ACLS ###"
	create-acls; echo
    fi

    if [[ ${#sa_output[@]} -gt 0 ]]; then
	echo "### API KEY CREDENTIALS; SAVE THESE! ###"
	print-api-keys
    fi
}

preflight-check() {
    local cont_d

    confluent environment list
    confluent kafka cluster list

    read -p "Continue? [y/N]: " cont_d
    if [[ $cont_d =~ ^[yY](es|ES)?$ ]]; then
	RESOURCE=$(confluent kafka cluster list -o json | jq -r '.[] | select(.is_current == true) | .id')
    else
	exit 0
    fi
}

# ############ #
# CLI FRONTEND #
# ############ #

FILES=()
parse-cli() {
    while [[ -n $1 ]]; do
	if [[ $1 =~ ^--[a-z].*$ ]]; then
	    FLAGS+="$1 "
	else
	    FILES+=($1)
	fi
	shift
    done
}

run-singleshot() {
    if [[ $FLAGS =~ -topics? ]]; then
	run-topics
    fi
}

run-main() {
    parse-cli "$@"

    if [[ $FLAGS =~ (build|refresh)-sa-cache ]]; then
	build-sa-cache-file "$CACHE_FILE" && \
	    echo "Successfully refreshed Service Account cache!"
	echo
    fi

    if [[ ${#FILES[@]} -gt 0 ]]; then
	echo "### CHECK ENVIRONMENT & CLUSTER ###"
	preflight-check; echo

	if [[ $FLAGS =~ ^--only-[a-z]+[[:space:]]*$ ]]; then
	    run-singleshot
	else
	    [[ ! $FLAGS =~ skip-topics ]] && run-topics
	    run-accounts
	fi
    fi
}

run-main "$@"
