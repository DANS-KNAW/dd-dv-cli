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

import nl.knaw.dans.lib.dataverse.DatasetApi;
import nl.knaw.dans.lib.dataverse.DataverseException;
import nl.knaw.dans.lib.dataverse.model.dataset.DatasetArchivalStatus;
import nl.knaw.dans.lib.dataverse.model.dataset.DatasetVersion;
import org.apache.hc.core5.http.HttpStatus;

import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * Helper methods for the commands that get, set and delete the archival status of dataset versions.
 */
final class ArchivalStatuses {
    // Message of the 404 response that Dataverse returns when a dataset version exists but has no archival status
    private static final String NOT_ARCHIVED_MESSAGE = "This dataset version has not been archived";

    private ArchivalStatuses() {
    }

    /**
     * Returns the archival status of a dataset version.
     *
     * @param api     the dataset API
     * @param version the version
     * @return the archival status, or empty if the version has no archival status
     * @throws IOException        when I/O problems occur during the interaction with Dataverse
     * @throws DataverseException when Dataverse fails to perform the request, e.g. because the version does not exist
     */
    static Optional<DatasetArchivalStatus> find(DatasetApi api, String version) throws IOException, DataverseException {
        try {
            return Optional.ofNullable(api.getArchivalStatus(version).getData());
        }
        catch (DataverseException e) {
            if (e.getStatus() == HttpStatus.SC_NOT_FOUND && e.getMessage() != null && e.getMessage().contains(NOT_ARCHIVED_MESSAGE)) {
                return Optional.empty();
            }
            throw e;
        }
    }

    /**
     * Returns the released and deaccessioned versions of a dataset, oldest first. Drafts are left out, because they are not archived.
     *
     * @param api the dataset API
     * @return the version numbers, e.g. "1.0"
     * @throws IOException        when I/O problems occur during the interaction with Dataverse
     * @throws DataverseException when Dataverse fails to perform the request
     */
    static List<String> findArchivableVersions(DatasetApi api) throws IOException, DataverseException {
        return api.getAllVersions(true, true).getData().stream()
            .filter(v -> "RELEASED".equals(v.getVersionState()) || "DEACCESSIONED".equals(v.getVersionState()))
            .sorted(Comparator.comparing(DatasetVersion::getVersionNumber).thenComparing(DatasetVersion::getVersionMinorNumber))
            .map(ArchivalStatuses::toVersionNumber)
            .toList();
    }

    static String toVersionNumber(DatasetVersion version) {
        return version.getVersionNumber() + "." + version.getVersionMinorNumber();
    }
}
