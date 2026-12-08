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
import nl.knaw.dans.lib.dataverse.DataverseClient;
import nl.knaw.dans.lib.dataverse.DataverseException;
import nl.knaw.dans.lib.dataverse.DataverseHttpResponse;
import nl.knaw.dans.lib.dataverse.model.dataset.ArchivalStatus;
import nl.knaw.dans.lib.dataverse.model.dataset.DatasetArchivalStatus;
import nl.knaw.dans.lib.dataverse.model.dataset.DatasetVersion;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import picocli.CommandLine;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;

public class ArchivalStatusCommandsTest {
    private static final String PID = "doi:10.5072/FK2/ABC";

    private final PrintStream originalOut = System.out;
    private final PrintStream originalErr = System.err;
    private final ByteArrayOutputStream out = new ByteArrayOutputStream();

    private DataverseClient client;
    private DatasetApi api;

    @BeforeEach
    void setUp() {
        client = Mockito.mock(DataverseClient.class);
        api = Mockito.mock(DatasetApi.class);
        Mockito.when(client.dataset(PID)).thenReturn(api);
        System.setOut(new PrintStream(out, true, StandardCharsets.UTF_8));
        System.setErr(new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8));
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);
        System.setErr(originalErr);
    }

    private static DatasetVersion version(int major, int minor, String state) {
        var v = new DatasetVersion();
        v.setVersionNumber(major);
        v.setVersionMinorNumber(minor);
        v.setVersionState(state);
        return v;
    }

    @SuppressWarnings("unchecked")
    private void givenVersions(DatasetVersion... versions) throws Exception {
        var response = (DataverseHttpResponse<List<DatasetVersion>>) Mockito.mock(DataverseHttpResponse.class);
        Mockito.when(response.getData()).thenReturn(List.of(versions));
        Mockito.when(api.getAllVersions(true, true)).thenReturn(response);
    }

    @SuppressWarnings("unchecked")
    private void givenArchivalStatus(String version, String status, String message) throws Exception {
        var response = (DataverseHttpResponse<DatasetArchivalStatus>) Mockito.mock(DataverseHttpResponse.class);
        Mockito.when(response.getData()).thenReturn(new DatasetArchivalStatus(status, message));
        Mockito.when(api.getArchivalStatus(version)).thenReturn(response);
    }

    private void givenNotArchived(String version) throws Exception {
        Mockito.when(api.getArchivalStatus(version)).thenThrow(new DataverseException(404, "This dataset version has not been archived"));
    }

    private String stdout() {
        return out.toString(StandardCharsets.UTF_8);
    }

    // Commands with a --version option for the dataset version cannot use mixinStandardHelpOptions; check that they still have -h/--help

    @Test
    void commands_with_version_option_show_help() {
        for (var helpOption : List.of("--help", "-h")) {
            for (var command : List.of(
                new DatasetGetArchivalStatus(client),
                new DatasetSetArchivalStatus(client),
                new DatasetDeleteArchivalStatus(client),
                new DatasetSetVersionNote(client),
                new DatasetArchiveVersion(client, null, null))) {
                out.reset();

                var exitCode = new CommandLine(command).execute(helpOption);

                assertThat(exitCode).as(command.getClass().getSimpleName() + " " + helpOption).isZero();
                assertThat(stdout()).as(command.getClass().getSimpleName()).contains("-h, --help", "--version");
            }
        }
        Mockito.verifyNoInteractions(api);
    }

    // dataset-set-archival-status

    @Test
    void set_sends_status_and_message() throws Exception {
        var exitCode = new CommandLine(new DatasetSetArchivalStatus(client))
            .execute(PID, "--version", "1.0", "--status", "success", "--location", "https://archive.example/bag");

        assertThat(exitCode).isZero();
        Mockito.verify(api).setArchivalStatus("1.0", ArchivalStatus.SUCCESS, "https://archive.example/bag");
    }

    @Test
    void set_accepts_status_in_upper_case() throws Exception {
        var exitCode = new CommandLine(new DatasetSetArchivalStatus(client))
            .execute(PID, "--version", "1.0", "--status", "FAILURE", "--message", "Checksum mismatch");

        assertThat(exitCode).isZero();
        Mockito.verify(api).setArchivalStatus("1.0", ArchivalStatus.FAILURE, "Checksum mismatch");
    }

    @Test
    void set_rejects_obsolete_status() {
        var exitCode = new CommandLine(new DatasetSetArchivalStatus(client))
            .execute(PID, "--version", "1.0", "--status", "obsolete", "--message", "x");

        assertThat(exitCode).isEqualTo(CommandLine.ExitCode.USAGE);
        Mockito.verifyNoInteractions(api);
    }

    @Test
    void set_rejects_unknown_status() {
        var exitCode = new CommandLine(new DatasetSetArchivalStatus(client))
            .execute(PID, "--version", "1.0", "--status", "archived", "--message", "x");

        assertThat(exitCode).isEqualTo(CommandLine.ExitCode.USAGE);
        Mockito.verifyNoInteractions(api);
    }

    @Test
    void set_rejects_draft() {
        var exitCode = new CommandLine(new DatasetSetArchivalStatus(client))
            .execute(PID, "--version", ":draft", "--status", "pending", "--message", "x");

        assertThat(exitCode).isEqualTo(CommandLine.ExitCode.USAGE);
        Mockito.verifyNoInteractions(api);
    }

    @Test
    void set_requires_version() {
        var exitCode = new CommandLine(new DatasetSetArchivalStatus(client))
            .execute(PID, "--status", "pending", "--message", "x");

        assertThat(exitCode).isEqualTo(CommandLine.ExitCode.USAGE);
        Mockito.verifyNoInteractions(api);
    }

    // dataset-delete-archival-status

    @Test
    void delete_deletes_status_of_given_version() throws Exception {
        var exitCode = new CommandLine(new DatasetDeleteArchivalStatus(client)).execute(PID, "--version", "2.0");

        assertThat(exitCode).isZero();
        Mockito.verify(api).deleteArchivalStatus("2.0");
    }

    @Test
    void delete_requires_version_or_all_versions() {
        var exitCode = new CommandLine(new DatasetDeleteArchivalStatus(client)).execute(PID);

        assertThat(exitCode).isEqualTo(CommandLine.ExitCode.USAGE);
        Mockito.verifyNoInteractions(api);
    }

    @Test
    void delete_does_not_accept_both_version_and_all_versions() {
        var exitCode = new CommandLine(new DatasetDeleteArchivalStatus(client)).execute(PID, "--version", "1.0", "--all-versions");

        assertThat(exitCode).isEqualTo(CommandLine.ExitCode.USAGE);
        Mockito.verifyNoInteractions(api);
    }

    @Test
    void delete_all_versions_deletes_only_versions_with_status() throws Exception {
        givenVersions(version(2, 0, "RELEASED"), version(1, 0, "DEACCESSIONED"), version(3, 0, "DRAFT"));
        givenArchivalStatus("1.0", "success", "https://archive.example/bag1");
        givenNotArchived("2.0");

        var exitCode = new CommandLine(new DatasetDeleteArchivalStatus(client)).execute(PID, "--all-versions");

        assertThat(exitCode).isZero();
        Mockito.verify(api).deleteArchivalStatus("1.0");
        Mockito.verify(api, Mockito.never()).deleteArchivalStatus("2.0");
        Mockito.verify(api, Mockito.never()).getArchivalStatus(":draft");
    }

    // dataset-get-archival-status

    @Test
    void get_without_version_lists_released_and_deaccessioned_versions_oldest_first() throws Exception {
        givenVersions(version(3, 0, "DRAFT"), version(2, 0, "RELEASED"), version(1, 1, "RELEASED"), version(1, 0, "DEACCESSIONED"));
        givenArchivalStatus("1.0", "success", "https://archive.example/bag1");
        givenArchivalStatus("1.1", "failure", "Checksum mismatch, retry later");
        givenNotArchived("2.0");

        var exitCode = new CommandLine(new DatasetGetArchivalStatus(client)).execute(PID);

        assertThat(exitCode).isZero();
        assertThat(stdout().lines()).containsExactly(
            "version,status,message",
            "1.0,success,https://archive.example/bag1",
            "1.1,failure,\"Checksum mismatch, retry later\"",
            "2.0,,");
    }

    @Test
    @SuppressWarnings("unchecked")
    void get_with_tag_shows_resolved_version_number() throws Exception {
        var response = (DataverseHttpResponse<DatasetVersion>) Mockito.mock(DataverseHttpResponse.class);
        Mockito.when(response.getData()).thenReturn(version(2, 1, "RELEASED"));
        Mockito.when(api.getVersion(":latest-published", true)).thenReturn(response);
        givenArchivalStatus("2.1", "pending", "Archiving started");

        var exitCode = new CommandLine(new DatasetGetArchivalStatus(client)).execute(PID, "--version", ":latest-published");

        assertThat(exitCode).isZero();
        assertThat(stdout().lines()).containsExactly(
            "version,status,message",
            "2.1,pending,Archiving started");
    }

    @Test
    void get_fails_without_output_on_other_errors() throws Exception {
        Mockito.when(api.getArchivalStatus(anyString())).thenThrow(new DataverseException(404, "Dataset version 1.0 of dataset 2 not found"));

        var exitCode = new CommandLine(new DatasetGetArchivalStatus(client)).execute(PID, "--version", "1.0");

        assertThat(exitCode).isEqualTo(1);
        assertThat(stdout()).isEmpty();
    }
}
