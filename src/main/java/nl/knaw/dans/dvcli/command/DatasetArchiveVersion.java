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

import io.dropwizard.util.DataSize;
import io.dropwizard.util.Duration;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.dvcli.config.ArchivalCopyConfig;
import nl.knaw.dans.lib.dataverse.DatabaseApi;
import nl.knaw.dans.lib.dataverse.DataverseClient;
import nl.knaw.dans.lib.dataverse.DataverseException;
import nl.knaw.dans.lib.dataverse.model.dataset.ArchivalStatus;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;
import org.apache.hc.core5.http.HttpStatus;
import picocli.CommandLine.ArgGroup;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.io.Closeable;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.Callable;

@Command(
    name = "dataset-archive-version",
    description = "Archives a specific dataset version or multiple dataset versions from a CSV file"
)
@Slf4j
@RequiredArgsConstructor
public class DatasetArchiveVersion extends AbstractDatabaseCmd implements Callable<Integer> {
    // Not mixinStandardHelpOptions: its --version would clash with the --version option for the dataset version, and picocli would then drop -h/--help as well
    @Option(names = { "-h", "--help" }, usageHelp = true, description = "Show this help message and exit.")
    private boolean help;

    private final DataverseClient dataverseClient;
    private final DatabaseApi dbApi;
    private final ArchivalCopyConfig archivalCopyConfig;

    @ArgGroup(multiplicity = "1")
    private ExclusiveOptions exclusiveOptions;

    static class ExclusiveOptions {
        @ArgGroup(exclusive = false)
        SingleVersionOptions singleVersion;

        @Option(names = { "-i",
            "--input-file" }, description = "Input CSV file (PID, MAJORVERSION, MINORVERSION). An optional NBN column, as produced by datasets-get-published --include-nbn, is accepted but ignored")
        File inputFile;
    }

    static class SingleVersionOptions {
        @Option(names = { "-p", "--pid" }, required = true, description = "Persistent Identifier of the dataset")
        String pid;

        @Option(names = { "-v", "--version" }, required = true, description = "Version of the dataset (e.g., 1.2)")
        String version;
    }

    @Option(names = { "--skip-pids-from", "-s" }, description = "Skip PIDs from the PID-column in the given CSV file")
    private File skipPidsFrom;

    @Option(names = { "--force", "-f" }, description = "Force re-archiving of already archived versions")
    private boolean force;

    @Option(names = {
        "--allow-rearchive-older-versions" }, description = "Allow re-archiving of older versions, even if newer, archived versions exist. Implies --force")
    private boolean allowRearchiveOlderVersions;

    @Option(names = { "--report", "-r" }, description = "Basename of the report containing skipped PIDs", required = true)
    private String reportBasename;

    @Option(names = { "-w", "--wait-between-items" }, description = "Wait period (in seconds) between items", defaultValue = "3")
    private int waitBetweenItems;

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    static class DatasetVersionKey {
        private String pid;
        private int major;
        private int minor;

        public String getVersionString() {
            return major + "." + minor;
        }
    }

    @Data
    @AllArgsConstructor
    static class InternalVersionInfo {
        private int major;
        private int minor;
        /**
         * The "status" field of the archival status of this version, or {@code null} if the version has no archival status.
         */
        private String archivalStatus;

        public boolean isArchived() {
            return ArchivalStatus.SUCCESS.getValue().equals(archivalStatus);
        }

        public boolean isArchivedOrBeingArchived() {
            return ArchivalStatus.SUCCESS.getValue().equals(archivalStatus) || ArchivalStatus.PENDING.getValue().equals(archivalStatus);
        }
    }

    @Data
    @AllArgsConstructor
    private static class ReportRecord {
        private String pid;
        private int major;
        private int minor;
        private String result;
        private String message;
    }

    @Override
    public Integer doCall() throws Exception {
        if (allowRearchiveOlderVersions) {
            force = true;
        }

        int successCount = 0;
        int failCount = 0;

        List<String> skippedPids = new ArrayList<>();
        List<String> pidsToSkipFromFile = new ArrayList<>();

        if (skipPidsFrom != null) {
            pidsToSkipFromFile = readPidsToSkip(skipPidsFrom);
            skippedPids.addAll(pidsToSkipFromFile);
        }

        try (var versionIterator = getVersionIterator();
            var reportWriter = new ReportWriter(reportBasename)) {

            while (versionIterator.hasNext()) {
                DatasetVersionKey key = versionIterator.next();

                if (skippedPids.contains(key.getPid())) {
                    if (pidsToSkipFromFile.contains(key.getPid())) {
                        log.info("Skipping {} {} because it is in the skip-list", key.getPid(), key.getVersionString());
                        reportWriter.writeRecord(
                            new ReportRecord(key.getPid(), key.getMajor(), key.getMinor(), "SKIPPED", "Skipped because it is in the skip-list"));
                    }
                    else {
                        log.info("Skipping {} {} because a previous version failed or was not archived", key.getPid(), key.getVersionString());
                        reportWriter.writeRecord(new ReportRecord(key.getPid(), key.getMajor(), key.getMinor(), "ERROR",
                            "Skipped because a previous version of this PID failed or was not archived"));
                        failCount++;
                    }
                    continue;
                }

                if (waitBetweenItems > 0 && (successCount > 0 || failCount > 0)) {
                    log.info("Waiting {} seconds before processing next item...", waitBetweenItems);
                    Thread.sleep(waitBetweenItems * 1000L);
                }

                checkFreeSpace();

                try {
                    processVersion(key);
                    reportWriter.writeRecord(new ReportRecord(key.getPid(), key.getMajor(), key.getMinor(), "OK", "Version archived successfully"));
                    successCount++;
                }
                catch (Exception e) {
                    log.error("Failed to archive {} {}: {}", key.getPid(), key.getVersionString(), e.getMessage());
                    skippedPids.add(key.getPid());
                    reportWriter.writeRecord(new ReportRecord(key.getPid(), key.getMajor(), key.getMinor(), "ERROR", e.getMessage()));
                    failCount++;
                }
            }
        }

        log.info("Finished: {} succeeded, {} failed/skipped", successCount, failCount);
        return failCount == 0 ? 0 : 1;
    }

    private long availableSpaceAt(Path target) throws IOException {
        try {
            return Files.getFileStore(target).getUsableSpace();
        }
        catch (IOException e) {
            log.warn("Failed to determine available space at {}: {}", target, e.getMessage());
            return -1;
        }
    }

    private void checkFreeSpace() throws IOException, InterruptedException {
        if (archivalCopyConfig != null) {
            Path outbox = archivalCopyConfig.getOutbox();
            long margin = archivalCopyConfig.getFreeSpaceMargin().toBytes();
            while (availableSpaceAt(outbox) < margin) {
                log.info("Not enough free space at {}. Waiting {} before retrying...", outbox, archivalCopyConfig.getSleep());
                Thread.sleep(archivalCopyConfig.getSleep().toMilliseconds());
            }
        }
    }

    private CloseableIterator<DatasetVersionKey> getVersionIterator() throws IOException {
        if (exclusiveOptions.inputFile != null) {
            return readCsv(exclusiveOptions.inputFile);
        }
        else {
            String[] versionParts = exclusiveOptions.singleVersion.version.split("\\.");
            int major = Integer.parseInt(versionParts[0]);
            int minor = versionParts.length > 1 ? Integer.parseInt(versionParts[1]) : 0;
            DatasetVersionKey key = new DatasetVersionKey(exclusiveOptions.singleVersion.pid, major, minor);
            return new CloseableIterator<>() {

                private boolean hasNext = true;

                @Override
                public void close() {
                }

                @Override
                public boolean hasNext() {
                    return hasNext;
                }

                @Override
                public DatasetVersionKey next() {
                    if (!hasNext) {
                        throw new NoSuchElementException();
                    }
                    hasNext = false;
                    return key;
                }
            };
        }
    }

    private interface CloseableIterator<T> extends Iterator<T>, Closeable {
    }

    private CloseableIterator<DatasetVersionKey> readCsv(File file) throws IOException {
        var parser = CSVParser.parse(file, StandardCharsets.UTF_8,
            CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).setTrim(true).get());
        var recordIterator = parser.iterator();

        return new CloseableIterator<>() {

            @Override
            public void close() throws IOException {
                parser.close();
            }

            @Override
            public boolean hasNext() {
                return recordIterator.hasNext();
            }

            @Override
            public DatasetVersionKey next() {
                CSVRecord record = recordIterator.next();
                String pid = record.get("PID");
                int major = Integer.parseInt(record.get("MAJORVERSION"));
                int minor = Integer.parseInt(record.get("MINORVERSION"));
                return new DatasetVersionKey(pid, major, minor);
            }
        };
    }

    private List<String> readPidsToSkip(File file) throws IOException {
        List<String> result = new ArrayList<>();
        try (var parser = CSVParser.parse(file, StandardCharsets.UTF_8,
            CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).setTrim(true).get())) {
            for (CSVRecord record : parser) {
                result.add(record.get("PID"));
            }
        }
        return result;
    }

    private void processVersion(DatasetVersionKey key) throws Exception {
        log.info("Processing {} version {}", key.getPid(), key.getVersionString());

        checkOtherVersions(key, fetchReleasedAndDeaccessionedVersionsFromDb(key.getPid()), allowRearchiveOlderVersions);

        if (force) {
            try {
                dataverseClient.dataset(key.getPid()).deleteArchivalStatus(key.getVersionString());
                log.info("Deleted archival status for {} version {} (force=true)", key.getPid(), key.getVersionString());
            }
            catch (DataverseException e) {
                if (e.getStatus() != HttpStatus.SC_NOT_FOUND) {
                    throw e;
                }
            }
        }

        dataverseClient.admin().submitDatasetVersionToArchive(key.getPid(), key.getVersionString(), true);
        log.info("Submitted {} version {} to archive", key.getPid(), key.getVersionString());

        waitForArchivalToFinish(key);
    }

    static void checkOtherVersions(DatasetVersionKey key, List<InternalVersionInfo> versions, boolean allowRearchiveOlderVersions) {
        for (InternalVersionInfo v : versions) {
            if (isDatasetVersionKeyPrecededBy(key, v) && !v.isArchived()) {
                String vStr = v.getMajor() + "." + v.getMinor();
                throw new IllegalStateException("Preceding version " + vStr + " is not archived (archival status: " + v.getArchivalStatus() + ")");
            }
            if (isDatasetVersionKeyFollowedBy(key, v) && v.isArchivedOrBeingArchived() && !allowRearchiveOlderVersions) {
                String vStr = v.getMajor() + "." + v.getMinor();
                throw new IllegalStateException(
                    "Succeeding version " + vStr + " is already archived or being archived (archival status: " + v.getArchivalStatus()
                        + "); refusing to archive " + key.getVersionString());
            }
        }
    }

    private static boolean isDatasetVersionKeyPrecededBy(DatasetVersionKey key, InternalVersionInfo v) {
        return v.getMajor() < key.getMajor() || (v.getMajor() == key.getMajor() && v.getMinor() < key.getMinor());
    }

    private static boolean isDatasetVersionKeyFollowedBy(DatasetVersionKey key, InternalVersionInfo v) {
        return v.getMajor() > key.getMajor() || (v.getMajor() == key.getMajor() && v.getMinor() > key.getMinor());
    }

    private void waitForArchivalToFinish(DatasetVersionKey key) throws Exception {
        log.info("Waiting for archival of {} version {} to finish...", key.getPid(), key.getVersionString());
        var startTime = System.currentTimeMillis();
        var timeout = 600_000L; // 10 minutes timeout for polling
        var interval = 5000L; // 5 seconds polling interval

        while (!isArchived(key)) {
            if (System.currentTimeMillis() - startTime > timeout) {
                throw new RuntimeException("Timeout waiting for archival to finish");
            }

            Thread.sleep(interval);
        }
    }

    /**
     * Checks whether the archival of the dataset version has finished successfully. Dataverse returns 200 OK as soon as the version has an archival
     * status; the actual state is in the "status" field of the response body.
     *
     * @param key the dataset version
     * @return {@code true} if the version was archived successfully, {@code false} if it has no archival status yet or the archival is pending
     * @throws IllegalStateException if the archival failed or has an unexpected status
     */
    boolean isArchived(DatasetVersionKey key) throws IOException {
        try {
            var archivalStatus = dataverseClient.dataset(key.getPid()).getArchivalStatus(key.getVersionString()).getData();
            var status = archivalStatus == null ? null : archivalStatus.getStatus();
            if (ArchivalStatus.SUCCESS.getValue().equals(status)) {
                return true;
            }
            if (status == null || ArchivalStatus.PENDING.getValue().equals(status)) {
                return false;
            }
            var message = archivalStatus.getMessage();
            if (ArchivalStatus.FAILURE.getValue().equals(status)) {
                throw new IllegalStateException("Archival of " + key.getPid() + " version " + key.getVersionString() + " failed: " + message);
            }
            throw new IllegalStateException(
                "Unexpected archival status '" + status + "' for " + key.getPid() + " version " + key.getVersionString() + ": " + message);
        }
        catch (DataverseException e) {
            String message = e.getMessage();
            if (e.getStatus() == HttpStatus.SC_NOT_FOUND
                && message != null
                && message.contains("This dataset version has not been archived")) {
                return false; // Not archived yet
            }
            else {
                throw new RuntimeException("Failed to check archival status for " + key.getPid() + " version " + key.getVersionString(), e);
            }
        }
    }

    private List<InternalVersionInfo> fetchReleasedAndDeaccessionedVersionsFromDb(String pid) throws Exception {
        String query = """
            SELECT dsv.versionnumber      AS MAJORVERSION,
                   dsv.minorversionnumber AS MINORVERSION,
                   dsv.archivalcopylocation::json ->> 'status' AS archivalstatus
            FROM datasetversion dsv
                     JOIN dvobject dvo ON dsv.dataset_id = dvo.id
            WHERE dvo.protocol || ':' || dvo.authority || '/' || dvo.identifier = ?
                 AND dsv.versionstate IN ('RELEASED', 'DEACCESSIONED')
            ORDER BY MAJORVERSION ASC, MINORVERSION ASC
            """;

        try (var context = dbApi.query(query, (ResultSet rs) -> {
            try {
                return new InternalVersionInfo(
                    rs.getInt("MAJORVERSION"),
                    rs.getInt("MINORVERSION"),
                    rs.getString("archivalstatus")
                );
            }
            catch (Exception e) {
                throw new RuntimeException("Failed to map ResultSet row to InternalVersionInfo", e);
            }
        })) {
            return context.executeFor(Collections.singletonList(new Object[] { pid }));
        }
    }

    private static class ReportWriter implements Closeable {
        private final CSVPrinter printer;
        private final File reportFile;
        private final PrintWriter out;

        public ReportWriter(String reportBasename) throws IOException {
            if (reportBasename != null) {
                String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd_HH:mm:ss"));
                this.reportFile = new File(reportBasename + "-" + timestamp + ".csv");
                this.out = new PrintWriter(new FileWriter(reportFile), true);
                this.printer = new CSVPrinter(out, CSVFormat.DEFAULT.builder()
                    .setHeader("PID", "MAJORVERSION", "MINORVERSION", "RESULT", "MESSAGE")
                    .get());
            }
            else {
                this.printer = null;
                this.reportFile = null;
                this.out = null;
            }
        }

        public void writeRecord(ReportRecord record) throws IOException {
            if (printer != null) {
                printer.printRecord(record.getPid(), record.getMajor(), record.getMinor(), record.getResult(), record.getMessage());
                // Ensure data is written to disk immediately; PrintWriter's autoFlush only works for println/printf/format.
                printer.flush();
            }
        }

        @Override
        public void close() throws IOException {
            if (printer != null) {
                printer.flush();
                printer.close();
                out.close();
                log.info("Report written to {}", reportFile.getAbsolutePath());
            }
        }
    }
}
