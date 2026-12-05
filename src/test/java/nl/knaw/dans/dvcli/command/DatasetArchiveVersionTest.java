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

import nl.knaw.dans.dvcli.command.DatasetArchiveVersion.DatasetVersionKey;
import nl.knaw.dans.dvcli.command.DatasetArchiveVersion.InternalVersionInfo;
import nl.knaw.dans.lib.dataverse.DatasetApi;
import nl.knaw.dans.lib.dataverse.DataverseClient;
import nl.knaw.dans.lib.dataverse.DataverseException;
import nl.knaw.dans.lib.dataverse.DataverseHttpResponse;
import nl.knaw.dans.lib.dataverse.model.dataset.DatasetArchivalStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class DatasetArchiveVersionTest {
    private static final String PID = "doi:10.5072/FK2/ABC";
    private static final DatasetVersionKey KEY = new DatasetVersionKey(PID, 2, 0);

    private DatasetApi datasetApi;
    private DatasetArchiveVersion command;

    @BeforeEach
    void setUp() {
        var client = Mockito.mock(DataverseClient.class);
        datasetApi = Mockito.mock(DatasetApi.class);
        Mockito.when(client.dataset(PID)).thenReturn(datasetApi);
        command = new DatasetArchiveVersion(client, null, null);
    }

    @SuppressWarnings("unchecked")
    private void givenArchivalStatus(String status, String message) throws Exception {
        var archivalStatus = new DatasetArchivalStatus();
        archivalStatus.setStatus(status);
        archivalStatus.setMessage(message);
        var response = (DataverseHttpResponse<DatasetArchivalStatus>) Mockito.mock(DataverseHttpResponse.class);
        Mockito.when(response.getData()).thenReturn(archivalStatus);
        Mockito.when(datasetApi.getArchivalStatus("2.0")).thenReturn(response);
    }

    @Test
    void isArchived_returns_true_for_status_success() throws Exception {
        givenArchivalStatus("success", "https://archive.example/bag");

        assertThat(command.isArchived(KEY)).isTrue();
    }

    @Test
    void isArchived_returns_false_for_status_pending() throws Exception {
        givenArchivalStatus("pending", "Archiving in progress");

        assertThat(command.isArchived(KEY)).isFalse();
    }

    @Test
    void isArchived_throws_with_message_for_status_failure() throws Exception {
        givenArchivalStatus("failure", "Successful archiving of earlier versions is required.");

        assertThatThrownBy(() -> command.isArchived(KEY))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("failed")
            .hasMessageContaining("Successful archiving of earlier versions is required.");
    }

    @Test
    void isArchived_throws_for_unexpected_status() throws Exception {
        givenArchivalStatus("obsolete", null);

        assertThatThrownBy(() -> command.isArchived(KEY))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Unexpected archival status 'obsolete'");
    }

    @Test
    void isArchived_returns_false_if_version_has_no_archival_status() throws Exception {
        Mockito.when(datasetApi.getArchivalStatus("2.0")).thenThrow(new DataverseException(404, "This dataset version has not been archived"));

        assertThat(command.isArchived(KEY)).isFalse();
    }

    @Test
    void isArchived_throws_on_other_dataverse_errors() throws Exception {
        Mockito.when(datasetApi.getArchivalStatus("2.0")).thenThrow(new DataverseException(403, "Superusers only."));

        assertThatThrownBy(() -> command.isArchived(KEY)).isInstanceOf(RuntimeException.class);
    }

    @Test
    void checkOtherVersions_accepts_successfully_archived_predecessor_and_unarchived_successor() {
        var versions = List.of(
            new InternalVersionInfo(1, 0, "success"),
            new InternalVersionInfo(2, 0, null),
            new InternalVersionInfo(2, 1, null));

        assertThatNoException().isThrownBy(() -> DatasetArchiveVersion.checkOtherVersions(KEY, versions, false));
    }

    @Test
    void checkOtherVersions_rejects_predecessor_with_failed_archival() {
        var versions = List.of(new InternalVersionInfo(1, 0, "failure"));

        assertThatThrownBy(() -> DatasetArchiveVersion.checkOtherVersions(KEY, versions, false))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Preceding version 1.0 is not archived");
    }

    @Test
    void checkOtherVersions_rejects_predecessor_with_pending_archival() {
        var versions = List.of(new InternalVersionInfo(1, 0, "pending"));

        assertThatThrownBy(() -> DatasetArchiveVersion.checkOtherVersions(KEY, versions, false))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Preceding version 1.0 is not archived");
    }

    @Test
    void checkOtherVersions_rejects_successor_that_is_archived_or_pending() {
        assertThatThrownBy(() -> DatasetArchiveVersion.checkOtherVersions(KEY, List.of(new InternalVersionInfo(2, 1, "success")), false))
            .hasMessageContaining("Succeeding version 2.1");
        assertThatThrownBy(() -> DatasetArchiveVersion.checkOtherVersions(KEY, List.of(new InternalVersionInfo(3, 0, "pending")), false))
            .hasMessageContaining("Succeeding version 3.0");
    }

    @Test
    void checkOtherVersions_accepts_successor_with_failed_archival() {
        var versions = List.of(new InternalVersionInfo(1, 0, "success"), new InternalVersionInfo(3, 0, "failure"));

        assertThatNoException().isThrownBy(() -> DatasetArchiveVersion.checkOtherVersions(KEY, versions, false));
    }

    @Test
    void checkOtherVersions_accepts_archived_successor_if_rearchiving_older_versions_is_allowed() {
        var versions = List.of(new InternalVersionInfo(3, 0, "success"));

        assertThatNoException().isThrownBy(() -> DatasetArchiveVersion.checkOtherVersions(KEY, versions, true));
    }
}
