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
import nl.knaw.dans.lib.dataverse.model.dataset.ArchivalStatus;
import picocli.CommandLine.Command;
import picocli.CommandLine.ITypeConverter;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Spec;
import picocli.CommandLine.TypeConversionException;

import java.util.Arrays;
import java.util.Iterator;
import java.util.Locale;
import java.util.concurrent.Callable;

@Command(
    name = "dataset-set-archival-status",
    description = "Sets the archival status of a dataset version. Only superusers can do this."
)
public class DatasetSetArchivalStatus extends AbstractDatasetCmd implements Callable<Integer> {
    // Not mixinStandardHelpOptions: its --version would clash with the --version option for the dataset version, and picocli would then drop -h/--help as well
    @Option(names = { "-h", "--help" }, usageHelp = true, description = "Show this help message and exit.")
    private boolean help;

    private static final String DRAFT = ":draft";

    @Spec
    private CommandSpec spec;

    @Option(names = { "--version" }, paramLabel = "<version>", required = true,
            description = "Version number (e.g. 1.0) or a tag such as :latest-published or :latest. A draft cannot be given an archival status.")
    private String version;

    @Option(names = { "--status" }, paramLabel = "<status>", required = true, converter = SettableStatusConverter.class,
            completionCandidates = SettableStatuses.class,
            description = "The archival status, one of: ${COMPLETION-CANDIDATES}")
    private ArchivalStatus status;

    @Option(names = { "--message", "--location" }, paramLabel = "<message>", required = true,
            description =
                "If the status is success: the location (URL) of the archival copy, shown as a link in the Dataverse UI. Otherwise: a description of the "
                    + "status, e.g. the cause of the failure, shown as a tooltip in the Dataverse UI.")
    private String message;

    public DatasetSetArchivalStatus(DataverseClient dataverseClient) {
        super(dataverseClient);
    }

    @Override
    public Integer call() {
        if (DRAFT.equals(version)) {
            throw new ParameterException(spec.commandLine(), "A draft cannot be given an archival status");
        }
        try {
            getDatasetApi().setArchivalStatus(version, status, message);
            System.err.println("Archival status of version " + version + " of dataset " + pid + " set to " + status.getValue());
            return 0;
        }
        catch (Exception e) {
            System.err.println("Error setting archival status: " + e.getMessage());
            return 1;
        }
    }

    static class SettableStatuses implements Iterable<String> {
        @Override
        public Iterator<String> iterator() {
            return Arrays.stream(ArchivalStatus.values())
                .filter(ArchivalStatus::isSettable)
                .map(ArchivalStatus::getValue)
                .iterator();
        }
    }

    static class SettableStatusConverter implements ITypeConverter<ArchivalStatus> {
        @Override
        public ArchivalStatus convert(String value) {
            try {
                var status = ArchivalStatus.fromValue(value.toLowerCase(Locale.ROOT));
                if (status.isSettable()) {
                    return status;
                }
            }
            catch (IllegalArgumentException e) {
                // fall through
            }
            throw new TypeConversionException(
                "'" + value + "' is not a valid archival status; valid values: " + String.join(", ", new SettableStatuses()));
        }
    }
}
