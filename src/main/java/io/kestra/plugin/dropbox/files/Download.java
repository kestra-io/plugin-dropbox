package io.kestra.plugin.dropbox.files;

import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.net.URI;

import org.slf4j.Logger;

import com.dropbox.core.InvalidAccessTokenException;
import com.dropbox.core.RateLimitException;
import com.dropbox.core.v2.DbxClientV2;
import com.dropbox.core.v2.files.DownloadErrorException;
import com.dropbox.core.v2.files.FileMetadata;
import com.google.common.annotations.VisibleForTesting;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.dropbox.AbstractDropboxTask;
import io.kestra.plugin.dropbox.DropboxClientFactory;
import io.kestra.plugin.dropbox.DropboxPaths;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@AllArgsConstructor
@Plugin(
    examples = {
        @Example(
            title = "Download a file from a specific Dropbox path.",
            full = true,
            code = """
                id: dropbox_download_file
                namespace: company.team
                tasks:
                  - id: download_report
                    type: io.kestra.plugin.dropbox.files.Download
                    accessToken: "{{ secret('DROPBOX_ACCESS_TOKEN') }}"
                    from: "/shared_reports/quarterly_report.csv"
                """
        ),
        @Example(
            title = "Download a file through an authenticated HTTP proxy.",
            full = true,
            code = """
                id: dropbox_download_via_proxy
                namespace: company.team
                tasks:
                  - id: download_report
                    type: io.kestra.plugin.dropbox.files.Download
                    accessToken: "{{ secret('DROPBOX_ACCESS_TOKEN') }}"
                    from: "/shared_reports/quarterly_report.csv"
                    proxy:
                      type: HTTP
                      address: proxy.internal
                      port: 3128
                      username: "{{ secret('PROXY_USER') }}"
                      password: "{{ secret('PROXY_PASSWORD') }}"
                """
        ),
        @Example(
            title = "Download a file using a path from a previous task's output.",
            full = true,
            code = """
                id: dropbox_download_dynamic_path
                namespace: company.team
                tasks:
                  - id: generate_path_file
                    type: io.kestra.plugin.core.storage.Write
                    content: "/dynamic/data/{{ execution.startDate }}.json"
                    # Kestra automatically generates the output URI
                  - id: download_dynamic_file
                    type: io.kestra.plugin.dropbox.files.Download
                    accessToken: "{{ secret('DROPBOX_ACCESS_TOKEN') }}"
                    from: "{{ outputs.generate_path_file.uri }}" # Reference the generated URI
                """
        )
    }
)
@Schema(
    title = "Download Dropbox file to storage",
    description = "Downloads a Dropbox file and writes it to Kestra internal storage. Source path must start with `/` or be read from a kestra:// URI. Fails if the path is missing or token lacks read access."
)
public class Download extends AbstractDropboxTask implements RunnableTask<Download.Output> {

    @ToString.Exclude
    @Schema(title = "Dropbox access token", description = "Token must allow reading the source path.")
    @NotNull
    @PluginProperty(group = "main", secret = true)
    private Property<String> accessToken;

    @Schema(
        title = "Path to download",
        description = "Literal Dropbox path or kestra:// URI containing the path. Must start with `/`, or be a Dropbox `id:`, `rev:` or `ns:` reference."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Object from;

    @Override
    public Output run(RunContext runContext) throws Exception {
        Logger logger = runContext.logger();

        String rPath = DropboxPaths.resolve(runContext, this.from, "from");

        DbxClientV2 client = this.createClient(runContext);

        File tempFile = runContext.workingDir().createTempFile().toFile();

        try (OutputStream outputStream = new FileOutputStream(tempFile)) {
            logger.info("Downloading file from Dropbox path: '{}'", rPath);

            FileMetadata metadata = client.files().downloadBuilder(rPath)
                .download(outputStream);

            URI kestraUri = runContext.storage().putFile(tempFile);

            logger.info("File '{}' ({} bytes) downloaded to Kestra storage: {}", metadata.getName(), metadata.getSize(), kestraUri);

            return Output.builder()
                .uri(kestraUri)
                .metadata(metadata)
                .build();

        } catch (InvalidAccessTokenException e) {
            logger.error("Invalid Dropbox access token", e);
            throw new Exception("Invalid Dropbox Access Token. Please check your secret or token.", e);
        } catch (RateLimitException e) {
            logger.error("Dropbox API rate limit exceeded", e);
            throw new Exception("Dropbox API rate limit exceeded. Please wait before trying again.", e);
        } catch (DownloadErrorException e) {
            if (e.errorValue.isPath() && e.errorValue.getPathValue().isNotFound()) {
                logger.error("File not found at Dropbox path '{}'", rPath, e);
                throw new Exception("File not found at Dropbox path: " + rPath, e);
            } else {
                logger.error("Could not download file from Dropbox '{}'. Error: {}", rPath, e.errorValue, e);
                throw new Exception("Could not download file. Verify the path exists and you have permissions. Error: " + e.errorValue.toString(), e);
            }
        }
    }

    @VisibleForTesting
    DbxClientV2 createClient(RunContext runContext) throws Exception {
        String rToken = runContext.render(this.accessToken).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("accessToken is required"));
        return DropboxClientFactory.create(runContext, rToken, this.getProxy());
    }

    @SuperBuilder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Downloaded file URI")
        private final URI uri;

        @Schema(title = "Downloaded file metadata")
        private final FileMetadata metadata;
    }
}
