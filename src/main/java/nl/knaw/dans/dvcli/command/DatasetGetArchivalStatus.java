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
import nl.knaw.dans.lib.dataverse.model.dataset.DatasetArchivalStatus;
import org.apache.commons.csv.CSVFormat;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;

@Command(
    name = "dataset-get-archival-status",
    description =
        "Prints the archival status of a dataset version, or of all released and deaccessioned versions of a dataset, as CSV with the columns "
            + "version, status and message. The status and message are empty for a version without archival status. Only superusers can do this."
)
public class DatasetGetArchivalStatus extends AbstractDatasetCmd implements Callable<Integer> {

    // Not mixinStandardHelpOptions: its --version would clash with the --version option for the dataset version, and picocli would then drop -h/--help as well
    @Option(names = { "-h", "--help" }, usageHelp = true, description = "Show this help message and exit.")
    private boolean help;

    @Option(names = { "--version" }, paramLabel = "<version>",
            description = "Version number (e.g. 1.0) or a tag such as :latest-published or :latest. If not specified, all released and deaccessioned versions are listed.")
    private String version;

    public DatasetGetArchivalStatus(DataverseClient dataverseClient) {
        super(dataverseClient);
    }

    @Override
    public Integer call() {
        try {
            var api = getDatasetApi();
            var versions = version == null
                ? ArchivalStatuses.findArchivableVersions(api)
                : List.of(resolveVersion(version));
            // Collect all rows first, so that nothing is printed if one of the requests fails
            var rows = new ArrayList<List<String>>();
            for (var v : versions) {
                var status = ArchivalStatuses.find(api, v);
                rows.add(
                    List.of(v, status.map(DatasetArchivalStatus::getStatus).orElse(""), status.map(DatasetArchivalStatus::getMessage).orElse("")));
            }
            var printer = CSVFormat.DEFAULT.builder().setHeader("version", "status", "message").get().print(System.out);
            printer.printRecords(rows);
            printer.flush();
            return 0;
        }
        catch (Exception e) {
            System.err.println("Error getting archival status: " + e.getMessage());
            return 1;
        }
    }

    /*
     * Resolves a tag such as :latest-published to the version number, so that the output shows the actual version. A draft has no version number, so its
     * tag is kept.
     */
    private String resolveVersion(String version) throws Exception {
        if (!version.startsWith(":")) {
            return version;
        }
        var resolved = getDatasetApi().getVersion(version, true).getData();
        return "DRAFT".equals(resolved.getVersionState()) ? version : ArchivalStatuses.toVersionNumber(resolved);
    }
}
