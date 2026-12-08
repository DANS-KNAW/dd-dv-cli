dd-dv-cli
=========

Dataverse command-line interface

SYNOPSIS
--------

```bash
# Banner management
dv banner-list
dv banner-add -m <message> [ -l <lang> ] [ --dismissible ]
dv banner-delete <id>

# Lock management
dv dataset-lock-add <databaseIdOrPid> <lock_type>
dv dataset-lock-delete <databaseIdOrPid> <lock_type>
dv dataset-lock-list <databaseIdOrPid>

# Storage drivers and direct upload
dv dataset-delete-storage-driver <databaseIdOrPid> <storageDriverLabel>
dv dataset-get-storage-driver <databaseIdOrPid>
dv dataset-set-storage-driver <databaseIdOrPid> <storageDriverLabel>
dv dataset-direct-upload [ --label <label> ] [ -d <directoryLabel> ] \
   [ --description <description> ] [ --resume ] [ --skip-checksum-on-resume ] \
   [ --keep-upload-state ] <databaseIdOrPid> <file>
dv storage-drivers-list

# Solr index management
dv index-status
dv index-clear
dv index-all
dv index-dataset <databaseIdOrPid>
dv index-dataverse <dataverseId>
dv index-clear-timestamps

# Reports
dv datasets-get-published [ --after <after> ] [ --archived ] [ --unarchived ] \
   [ --updatecurrent ] [ --include-nbn ] [ -o <outputFile> [ -b <batchSize> ] ]
dv filemetas-get-published -o <outputFile> [ --dataset-pid ] [ --label ] \
   [ --directory-label ]
dv datasets-get-storage-size [ -b <base> ] [ --min-size <minSize> ] \ 
   [ --min-files <minFiles> ] [ --max-size <maxSize> ] [ --max-files <maxFiles> ] \
   [ -o <outputFile> ]
dv dataverses-collect-storage-usage [ -m <maxDepth> ] [ -o <outputFile> ] \
   [ -f { csv | json } ]

# Settings
dv settings-get <key>
dv settings-put <key> <value>
dv settings-list

# Workflow management
dv workflow-add -i <inputJson>
dv workflow-list
dv workflow-get <workflowId>
dv workflow-delete <workflowId>
dv workflow-list-defaults
dv workflow-get-default <triggerType>
dv workflow-set-default <triggerType> <workflowId>
dv workflow-delete-default <triggerType>
dv workflow-get-ip-whitelist
dv workflow-set-ip-whitelist <ipWhitelist>
dv workflow-delete-ip-whitelist

# Metadata export
dv metadata-export-all [ -f | --force ] [ --older-than <date> ] [ --formats <formats> ]
dv metadata-export-clear-timestamps
dv metadata-export-dataset <databaseIdOrPid> [ --formats <formats> ]

# Dataset management
dv dataverse-create-dataset [ --alias <collectionAlias> ] [ --publish { yes | no } ] \
   [ --timeout <timeout> ] [ --wait-between-rows <wait> ] [ --reports-dir <dir> ] \
   { <field>=<value> ... | -i <inputCsv> }
dv dataset-edit-metadata [ --expectedState <state> ] [ --expectInReview { yes | no } ] \
   [ --publishVersion { major | minor | leave-draft | no } ] [ --versionNote <note> ] \
   [ --replace ] [ --skip-code <code> ] [ --timeout <timeout> ] \
   [ --wait-between-rows <wait> ] [ --reports-dir <dir> ] \
   { { --datasetId <databaseIdOrPid> | --pid <pid> | --databaseId <databaseId> } <field>=<value> ... \
   | -i <inputCsv> }
dv dataset-update-registration-metadata { -i <inputFile> | <pid> }
dv dataset-publish [ { --major | --minor | --updatecurrent } ] [ --versionNote <note> ] \
   <databaseIdOrPid>
dv dataset-set-versionNote [ --version <version> ] <databaseIdOrPid> <versionNote>

# Archiving
dv dataset-archive-version [ --skip-pids-from <skipPidsFrom> ] [ --force ] \
   [ --allow-rearchive-older-versions ] --report <reportBasename> \
   [ -w <waitBetweenItems> ] { -p <pid> -v <version> | -i <inputFile> }
dv dataset-get-archival-status [ --version <version> ] <databaseIdOrPid>
dv dataset-set-archival-status --version <version> \
    --status { pending | success | failure } \
    { --message | --location } <message> <databaseIdOrPid>
dv dataset-delete-archival-status { --version <version> | --all-versions } \
    <databaseIdOrPid>

# Misc management
dv notifications-truncate [ --user <userId> ] --keep <keep>
dv users-import -i <inputCsv> -k <builtinUsersKey> [ --dry-run ]

```

For more information on a subcommand use:

```bash
dv <subcommand> --help
```

### Archival status

The archival status of a dataset version consists of a status and a message. The status is `pending`, `success`, `failure` or `obsolete`.
Dataverse sets `obsolete` itself, when the metadata of an archived version is updated in place, so it cannot be set with
`dataset-set-archival-status`. If the status is `success`, the message is the location (URL) of the archival copy, which the Dataverse UI shows as a
link in the versions tab of the dataset. Otherwise, the message describes the status, e.g. the cause of a failure.

Drafts are not archived: `dataset-set-archival-status` does not accept `--version :draft`, and `dataset-get-archival-status` and
`dataset-delete-archival-status --all-versions` only process the released and deaccessioned versions. Only superusers can get, set or delete the
archival status.
