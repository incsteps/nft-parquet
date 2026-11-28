package com.incsteps.nftest.parquet;

import com.jerolba.carpet.CarpetParquetWriter;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalOutputFile;

public final class Fixtures {
    public record Row(String id, Double score, Boolean called) {}
    public record Projection(String id, Double score) {}
    public record NestedRow(String id, Details details, List<String> labels) {}
    public record Details(int count, String description) {}

    public static <T> void write(Path file, Class<T> type, List<T> rows,
            CompressionCodecName codec, String writer) throws IOException {
        try (var output = CarpetParquetWriter.builder(new LocalOutputFile(file), type)
                .withCompressionCodec(codec)
                .withExtraMetaData("fixture-writer", writer)
                .build()) {
            for (T row : rows) {
                output.write(row);
            }
        }
    }
}
