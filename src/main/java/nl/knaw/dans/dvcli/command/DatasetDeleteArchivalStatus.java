/*
 * Copyright (C) 2026 DANS - Data Archiving and Networked Services (info@dans.knaw.nl)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package nl.knaw.dans.dvcli.command;

import nl.knaw.dans.lib.dataverse.DataverseClient;
import picocli.CommandLine.ArgGroup;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.util.concurrent.Callable;

@Command(
    name = "dataset-delete-archival-status",
    description = "Deletes the archival status of a dataset version, or of all released and deaccessioned versions of a dataset. Only superusers can do this."
)
public class DatasetDeleteArchivalStatus extends AbstractDatasetCmd implements Callable<Integer> {

    // Not mixinStandardHelpOptions: its --version would clash with the --version option for the dataset version, and picocli would then drop -h/--help as well
    @Option(names = { "-h", "--help" }, usageHelp = true, description = "Show this help message and exit.")
    private boolean help;

    @ArgGroup(exclusive = true, multiplicity = "1")
    private Target target;

    static class Target {
        @Option(names = { "--version" }, paramLabel = "<version>", required = true,
                description = "Version number (e.g. 1.0) or a tag such as :latest-published or :latest")
        private String version;

        @Option(names = { "--all-versions" }, required = true,
                description = "Delete the archival status of all released and deaccessioned versions of the dataset")
        private boolean allVersions;
    }

    public DatasetDeleteArchivalStatus(DataverseClient dataverseClient) {
        super(dataverseClient);
    }

    @Override
    public Integer call() {
        try {
            var api = getDatasetApi();
            if (target.version != null) {
                api.deleteArchivalStatus(target.version);
                System.err.println("Deleted archival status of version " + target.version + " of dataset " + pid);
                return 0;
            }
            var deleted = 0;
            for (var version : ArchivalStatuses.findArchivableVersions(api)) {
                var status = ArchivalStatuses.find(api, version);
                if (status.isPresent()) {
                    api.deleteArchivalStatus(version);
                    System.err.println("Deleted archival status '" + status.get().getStatus() + "' of version " + version);
                    deleted++;
                }
            }
            System.err.println("Deleted the archival status of " + deleted + " version(s) of dataset " + pid);
            return 0;
        }
        catch (Exception e) {
            System.err.println("Error deleting archival status: " + e.getMessage());
            return 1;
        }
    }
}
