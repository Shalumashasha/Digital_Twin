//working final

package com.eminds.sinks;

import com.eminds.config.FlinkInfluxDBConfig;
import com.eminds.config.ConfigState;
import io.minio.BucketExistsArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.UploadObjectArgs;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

public class MinioSink extends RichSinkFunction<String> {
    private static final long serialVersionUID = 3L;
    private static final Logger log = LoggerFactory.getLogger(MinioSink.class);

    private FlinkInfluxDBConfig config;
    private transient MinioClient minioClient;
    private transient DateTimeFormatter timestampFormatter;

    // Track upload statistics
    private transient int uploadCount;
    private transient long totalBytesUploaded;

    public MinioSink(FlinkInfluxDBConfig config) {
        this.config = config;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        log.info("Initializing MinIO sink...");
        timestampFormatter = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss")
                .withZone(ZoneId.systemDefault());

        uploadCount = 0;
        totalBytesUploaded = 0;

        initializeMinioClient();
    }

    @Override
    public void invoke(String csvData, Context context) throws Exception {
        // Refresh config
        FlinkInfluxDBConfig globalConfig = ConfigState.getConfig();
        if (globalConfig != null) {
            this.config = globalConfig;
        }

        if (minioClient == null) {
            initializeMinioClient();
        }

        try {
            String timestamp = timestampFormatter.format(Instant.now());
            String objectName = String.format("%s/%s-casual-data_%s_%d.csv",
                    config.getMinioBasePath(), config.getSubAssetId(), timestamp, uploadCount + 1);

            java.nio.file.Path tempFile = Files.createTempFile("minio-sink-", ".csv");
            Files.write(tempFile, csvData.getBytes());

            if (config.isLoggingEnabled()) {
                log.info("Uploading CSV to MinIO...");
                log.info("   Upload #{}", uploadCount + 1);
                log.info("   Bucket: {}", config.getMinioBucket());
                log.info("   Object: {}", objectName);
                log.info("   Size: {} bytes", csvData.length());
                log.info("   Data Rows: {}", csvData.split("\n").length - 1);
            }

            minioClient.uploadObject(
                    UploadObjectArgs.builder()
                            .bucket(config.getMinioBucket())
                            .object(objectName)
                            .filename(tempFile.toString())
                            .contentType("text/csv")
                            .build());

            Files.deleteIfExists(tempFile);

            uploadCount++;
            totalBytesUploaded += csvData.length();

            if (config.isLoggingEnabled()) {
                log.info("Successfully uploaded CSV to MinIO: {}/{}",
                        config.getMinioBucket(), objectName);
                log.info("Upload Statistics - Count: {}, Total Bytes: {}",
                        uploadCount, totalBytesUploaded);
            }
        } catch (Exception e) {
            log.error("Failed to upload CSV to MinIO: {}", e.getMessage(), e);
            throw new RuntimeException("MinIO upload failed", e);
        }
    }

    private void initializeMinioClient() throws Exception {
        try {
            log.info("Initializing MinIO client...");
            log.info("   Endpoint: {}", config.getMinioEndpoint());
            log.info("   Bucket: {}", config.getMinioBucket());
            log.info("   Base Path: {}", config.getMinioBasePath());

            minioClient = MinioClient.builder()
                    .endpoint(config.getMinioEndpoint())
                    .credentials(config.getMinioAccessKey(), config.getMinioSecretKey())
                    .build();

            boolean found = minioClient.bucketExists(
                    BucketExistsArgs.builder().bucket(config.getMinioBucket()).build()
            );

            if (!found) {
                log.info("Creating MinIO bucket: {}", config.getMinioBucket());
                minioClient.makeBucket(MakeBucketArgs.builder().bucket(config.getMinioBucket()).build());
                log.info("Created MinIO bucket successfully");
            } else {
                log.info("Using existing MinIO bucket: {}", config.getMinioBucket());
            }
        } catch (Exception e) {
            log.error("MinIO client initialization failed: {}", e.getMessage(), e);
            throw new RuntimeException("MinIO client initialization failed", e);
        }
    }

    @Override
    public void close() throws Exception {
        log.info("MinIO sink closed");
        log.info("Final Upload Statistics - Count: {}, Total Bytes: {}",
                uploadCount, totalBytesUploaded);
    }
}
