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

package nl.knaw.dans.dvcli;

import io.dropwizard.util.DataSize;
import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.dvcli.command.BannerAdd;
import nl.knaw.dans.dvcli.command.BannerDelete;
import nl.knaw.dans.dvcli.command.BannerList;
import nl.knaw.dans.dvcli.command.DatasetArchiveVersion;
import nl.knaw.dans.dvcli.command.DatasetDeleteArchivalStatus;
import nl.knaw.dans.dvcli.command.DatasetGetArchivalStatus;
import nl.knaw.dans.dvcli.command.DatasetSetArchivalStatus;
import nl.knaw.dans.dvcli.command.DatasetDeleteStorageDriver;
import nl.knaw.dans.dvcli.command.DatasetDirectUpload;
import nl.knaw.dans.dvcli.command.DatasetEditMetadata;
import nl.knaw.dans.dvcli.command.DatasetGetStorageDriver;
import nl.knaw.dans.dvcli.command.DatasetLockAdd;
import nl.knaw.dans.dvcli.command.DatasetLockDelete;
import nl.knaw.dans.dvcli.command.DatasetLockList;
import nl.knaw.dans.dvcli.command.DatasetPublish;
import nl.knaw.dans.dvcli.command.DatasetSetStorageDriver;
import nl.knaw.dans.dvcli.command.DatasetSetVersionNote;
import nl.knaw.dans.dvcli.command.DatasetUpdateRegistrationMetadata;
import nl.knaw.dans.dvcli.command.DatasetsGetPublished;
import nl.knaw.dans.dvcli.command.DatasetsGetStorageSize;
import nl.knaw.dans.dvcli.command.DatafilesGetPublished;
import nl.knaw.dans.dvcli.command.DataverseCreateDataset;
import nl.knaw.dans.dvcli.command.DataversesCollectStorageUsage;
import nl.knaw.dans.dvcli.command.FilemetasGetPublished;
import nl.knaw.dans.dvcli.command.IndexAll;
import nl.knaw.dans.dvcli.command.IndexClear;
import nl.knaw.dans.dvcli.command.IndexClearTimestamps;
import nl.knaw.dans.dvcli.command.IndexDataset;
import nl.knaw.dans.dvcli.command.IndexDataverse;
import nl.knaw.dans.dvcli.command.IndexStatus;
import nl.knaw.dans.dvcli.command.MetadataExportAll;
import nl.knaw.dans.dvcli.command.MetadataExportClearTimestamps;
import nl.knaw.dans.dvcli.command.MetadataExportDataset;
import nl.knaw.dans.dvcli.command.NotificationsTruncate;
import nl.knaw.dans.dvcli.command.SettingsGet;
import nl.knaw.dans.dvcli.command.SettingsList;
import nl.knaw.dans.dvcli.command.SettingsPut;
import nl.knaw.dans.dvcli.command.StorageDriversList;
import nl.knaw.dans.dvcli.command.UsersImport;
import nl.knaw.dans.dvcli.command.WorkflowAdd;
import nl.knaw.dans.dvcli.command.WorkflowDelete;
import nl.knaw.dans.dvcli.command.WorkflowDeleteDefault;
import nl.knaw.dans.dvcli.command.WorkflowDeleteIpWhitelist;
import nl.knaw.dans.dvcli.command.WorkflowGet;
import nl.knaw.dans.dvcli.command.WorkflowGetDefault;
import nl.knaw.dans.dvcli.command.WorkflowGetIpWhitelist;
import nl.knaw.dans.dvcli.command.WorkflowList;
import nl.knaw.dans.dvcli.command.WorkflowListDefaults;
import nl.knaw.dans.dvcli.command.WorkflowSetDefault;
import nl.knaw.dans.dvcli.command.WorkflowSetIpWhitelist;
import nl.knaw.dans.dvcli.config.DdDvCliConfig;
import nl.knaw.dans.lib.util.PicocliVersionProvider;
import picocli.CommandLine;
import picocli.CommandLine.Command;

@Command(name = "dv",
         mixinStandardHelpOptions = true,
         versionProvider = PicocliVersionProvider.class,
         description = "Dataverse command-line interface")
@Slf4j
public class DdDvCli extends nl.knaw.dans.lib.util.AbstractCommandLineApp<DdDvCliConfig> {
    public static void main(String[] args) throws Exception {
        new DdDvCli().run(args);
    }

    public String getName() {
        return "Dataverse command-line interface";
    }

    @Override
    public void configureCommandLine(CommandLine commandLine, DdDvCliConfig config) {
        // Build the Dataverse API client using the same approach as dd-dataverse-cli
        log.debug("Building Dataverse client");
        var dataverseClient = config.getApi().build();

        log.debug("Configuring command line for dv commands");
        commandLine.addSubcommand(new BannerList(dataverseClient.admin()));
        commandLine.addSubcommand(new BannerAdd(dataverseClient.admin()));
        commandLine.addSubcommand(new BannerDelete(dataverseClient.admin()));
        commandLine.addSubcommand(new SettingsGet(dataverseClient.admin()));
        commandLine.addSubcommand(new SettingsPut(dataverseClient.admin()));
        commandLine.addSubcommand(new SettingsList(dataverseClient.admin()));
        commandLine.addSubcommand(new DatasetLockAdd(dataverseClient));
        commandLine.addSubcommand(new DatasetLockDelete(dataverseClient));
        commandLine.addSubcommand(new DatasetLockList(dataverseClient));
        commandLine.addSubcommand(new DatasetDeleteStorageDriver(dataverseClient));
        commandLine.addSubcommand(new DatasetGetStorageDriver(dataverseClient));
        commandLine.addSubcommand(new DatasetSetStorageDriver(dataverseClient));
        commandLine.addSubcommand(new DatasetDirectUpload(dataverseClient, config.getExternalBaseUrl(), config.getApi().getApiKey()));
        commandLine.addSubcommand(new DatasetEditMetadata(
            dataverseClient,
            config.getEditMetadata() != null ? config.getEditMetadata().getReportsDir() : null
        ));
        commandLine.addSubcommand(new DatasetPublish(dataverseClient));
        commandLine.addSubcommand(new DatasetSetVersionNote(dataverseClient));
        commandLine.addSubcommand(new DataverseCreateDataset(
            dataverseClient,
            config.getEditMetadata() != null ? config.getEditMetadata().getReportsDir() : null
        ));
        commandLine.addSubcommand(new StorageDriversList(dataverseClient.admin()));
        commandLine.addSubcommand(new IndexStatus(dataverseClient.solrIndex()));
        commandLine.addSubcommand(new IndexClear(dataverseClient.solrIndex()));
        commandLine.addSubcommand(new IndexAll(dataverseClient.solrIndex()));
        commandLine.addSubcommand(new IndexDataset(dataverseClient.solrIndex()));
        commandLine.addSubcommand(new IndexDataverse(dataverseClient.solrIndex()));
        commandLine.addSubcommand(new IndexClearTimestamps(dataverseClient.solrIndex()));
        commandLine.addSubcommand(new NotificationsTruncate(dataverseClient.database()));
        commandLine.addSubcommand(new DatasetsGetPublished(dataverseClient.database()));
        commandLine.addSubcommand(new DatafilesGetPublished(dataverseClient.database()));
        commandLine.addSubcommand(new FilemetasGetPublished(dataverseClient.database()));
        commandLine.addSubcommand(new DatasetsGetStorageSize(dataverseClient.database()));
        commandLine.addSubcommand(new DataversesCollectStorageUsage(dataverseClient));
        commandLine.addSubcommand(new DatasetArchiveVersion(dataverseClient, dataverseClient.database(), config.getArchivalCopy()));
        commandLine.addSubcommand(new DatasetGetArchivalStatus(dataverseClient));
        commandLine.addSubcommand(new DatasetSetArchivalStatus(dataverseClient));
        commandLine.addSubcommand(new DatasetDeleteArchivalStatus(dataverseClient));
        commandLine.addSubcommand(new DatasetUpdateRegistrationMetadata(dataverseClient));
        commandLine.addSubcommand(new UsersImport(dataverseClient));
        commandLine.addSubcommand(new WorkflowAdd(dataverseClient.workflows()));
        commandLine.addSubcommand(new WorkflowList(dataverseClient.workflows()));
        commandLine.addSubcommand(new WorkflowGet(dataverseClient.workflows()));
        commandLine.addSubcommand(new WorkflowDelete(dataverseClient.workflows()));
        commandLine.addSubcommand(new WorkflowListDefaults(dataverseClient.workflows()));
        commandLine.addSubcommand(new WorkflowGetDefault(dataverseClient.workflows()));
        commandLine.addSubcommand(new WorkflowSetDefault(dataverseClient.workflows()));
        commandLine.addSubcommand(new WorkflowDeleteDefault(dataverseClient.workflows()));
        commandLine.addSubcommand(new WorkflowGetIpWhitelist(dataverseClient.workflows()));
        commandLine.addSubcommand(new WorkflowSetIpWhitelist(dataverseClient.workflows()));
        commandLine.addSubcommand(new WorkflowDeleteIpWhitelist(dataverseClient.workflows()));
        commandLine.addSubcommand(new MetadataExportAll(dataverseClient.metadataExport()));
        commandLine.addSubcommand(new MetadataExportClearTimestamps(dataverseClient.metadataExport()));
        commandLine.addSubcommand(new MetadataExportDataset(dataverseClient.metadataExport()));

        // Must be called last to ensure it is available to subcommands (see JavaDoc of registerConverter)
        commandLine.registerConverter(DataSize.class, DataSize::parse);
    }
}
