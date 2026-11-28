/*
 * Copyright 2025, Incremental Steps Software Solution
 *
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.incsteps.nftest.parquet

import groovy.transform.CompileStatic
import com.jerolba.carpet.CarpetParquetReader
import groovy.json.JsonOutput
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.io.LocalInputFile
import org.apache.parquet.schema.GroupType
import org.apache.parquet.schema.OriginalType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Type
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.*

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.temporal.TemporalAccessor


/**
 *
 * @author Jorge Aguilera <jorge@incsteps.com>
 */
@CompileStatic
class ParquetWrapper {

    private final File parquetFile
    private final Map arguments

    ParquetWrapper(File parquetFile, Map arguments) {
        this.parquetFile = parquetFile
        this.arguments = arguments
    }

    long getRowCount() {
        return rowCount()
    }

    long rowCount() {
        try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(parquetFile.toPath()))) {
            return reader.recordCount
        }
    }

    int getColumnCount() {
        return columnCount()
    }

    int columnCount() {
        return columnNames().length
    }

    Map<String, Class<?>> getSchema() {
        return schema()
    }

    Map<String, Class<?>> schema() {
        def inputFile = new LocalInputFile(parquetFile.toPath())
        Map<String, Class<?>> result = [:]

        try (ParquetFileReader reader = ParquetFileReader.open(inputFile)) {
            def metadata = reader.getFooter()
            def messageType = metadata.getFileMetaData().getSchema()

            messageType.fields.each { Type type ->
                extractFields(type, "", result)
            }
        }
        return result
    }

    String[] getColumnNames() {
        return columnNames()
    }

    String[] columnNames() {
        try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(parquetFile.toPath()))) {
            return reader.footer.fileMetaData.schema.fields.collect { Type type -> type.name } as String[]
        }
    }

    List<Object[]> getRows() {
        return rows()
    }

    List<Object[]> rows() {
        rowMaps.collect { Map<String, Object> row -> row.values().toArray() }
    }

    Object[] getRowIndex(long index) {
        return rowIndex(index)
    }

    Object[] rowIndex(long index) {
        if (index < 0) {
            throw new IllegalArgumentException('Row index must be non-negative')
        }

        try (ParquetReader<Map> reader = openReader(Map)) {
            long remaining = Math.max(0L, index - 1L)
            Map row
            while ((row = reader.read()) != null) {
                if (remaining-- == 0L) {
                    return row.values().toArray()
                }
            }
        }
        throw new NoSuchElementException("No Parquet row at index ${index}")
    }

    List<Map<String, Object>> getRowMaps() {
        (List<Map<String, Object>>) (List) readRows(Map)
    }

    <T> List<T> read(Class<T> recordClass) {
        if (recordClass == null || !recordClass.isRecord()) {
            throw new IllegalArgumentException('read requires a Java record class')
        }
        readRows(recordClass)
    }

    Map<String, Object> getSchemaDetails() {
        withFooter { ParquetMetadata footer ->
            GroupType schema = footer.fileMetaData.schema
            [name: schema.name, fields: schema.fields.collect { Type field -> describeField(field) }] as Map<String, Object>
        }
    }

    int getRowGroupCount() {
        withFooter { ParquetMetadata footer -> footer.blocks.size() }
    }

    List<String> getCompressionCodecs() {
        withFooter { ParquetMetadata footer ->
            Set<String> codecs = new TreeSet<>()
            for (def group : footer.blocks) {
                for (def column : group.columns) {
                    codecs.add(column.codec.name())
                }
            }
            new ArrayList<String>(codecs)
        }
    }

    List<Map<String, Object>> getRowGroups() {
        withFooter { ParquetMetadata footer ->
            List<Map<String, Object>> groups = []
            footer.blocks.eachWithIndex { group, int index ->
                groups.add([
                    index: index, rowCount: group.rowCount, totalByteSize: group.totalByteSize,
                    columns: group.columns.collect { column ->
                        [path: column.path.toArray().toList(), codec: column.codec.name(),
                         valueCount: column.valueCount, compressedSize: column.totalSize,
                         uncompressedSize: column.totalUncompressedSize]
                    }
                ] as Map<String, Object>)
            }
            groups
        }
    }

    Map<String, Object> snapshot(Map options = [:]) {
        if (options.keySet().any { it != 'compact' } ||
                (options.containsKey('compact') && !(options.get('compact') instanceof Boolean))) {
            throw new IllegalArgumentException('snapshot accepts only a Boolean compact option')
        }

        boolean compact = options.get('compact') == true
        Map<String, Object> details = schemaDetails
        String digest = snapshotDigest(columnNames, compact ? details : null)
        if (compact) {
            return [file: parquetFile.name, codecs: compressionCodecs,
                    schema_and_rows_sha256: digest] as Map<String, Object>
        }
        [file: parquetFile.name, schema: details, codecs: compressionCodecs,
         rows_sha256: digest] as Map<String, Object>
    }

    private String snapshotDigest(String[] columns, Map<String, Object> details) {
        MessageDigest digest = MessageDigest.getInstance('SHA-256')
        if (details != null) {
            updateDigest(digest, '[' + JsonOutput.toJson(details) + ',')
        }
        updateDigest(digest, '[')
        try (ParquetReader<Map> reader = openReader(Map)) {
            boolean first = true
            Map row
            while ((row = reader.read()) != null) {
                if (!first) {
                    updateDigest(digest, ',')
                }
                List<Object> values = columns.collect { String column -> snapshotValue(row.get(column)) }
                updateDigest(digest, JsonOutput.toJson(values))
                first = false
            }
        }
        updateDigest(digest, details == null ? ']' : ']]')
        digest.digest().encodeHex().toString()
    }

    private static void updateDigest(MessageDigest digest, String text) {
        digest.update(text.getBytes(StandardCharsets.UTF_8))
    }

    private static Object snapshotValue(Object value) {
        if ((value instanceof Double || value instanceof Float) &&
                !Double.isFinite(((Number) value).doubleValue())) {
            return value.toString()
        }
        if (value instanceof byte[]) {
            return Base64.encoder.encodeToString((byte[]) value)
        }
        if (value instanceof TemporalAccessor || value instanceof UUID) {
            return value.toString()
        }
        if (value instanceof List) {
            return ((List) value).collect { item -> snapshotValue(item) }
        }
        if (value instanceof Map) {
            List<List<Object>> entries = ((Map) value).entrySet().collect { Map.Entry entry ->
                [snapshotValue(entry.key), snapshotValue(entry.value)]
            }
            return entries.sort { List<Object> entry -> JsonOutput.toJson(entry[0]) }
        }
        value
    }

    private <T> ParquetReader<T> openReader(Class<T> rowClass) {
        CarpetParquetReader.builder(new LocalInputFile(parquetFile.toPath()), rowClass)
                .failOnNullForPrimitives(true)
                .failNarrowingPrimitiveConversion(true)
                .build()
    }

    private <T> List<T> readRows(Class<T> rowClass) {
        try (ParquetReader<T> reader = openReader(rowClass)) {
            List<T> rows = []
            T row
            while ((row = reader.read()) != null) {
                rows.add(row)
            }
            return rows
        }
    }

    private <T> T withFooter(Closure<T> inspect) {
        try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(parquetFile.toPath()))) {
            return inspect.call(reader.footer)
        }
    }

    private static Map<String, Object> describeField(Type field) {
        Map<String, Object> result = [
            name: field.name,
            repetition: field.repetition.name(),
            nullable: field.repetition == Type.Repetition.OPTIONAL,
            physicalType: field.primitive ? field.asPrimitiveType().primitiveTypeName.name() : null,
            logicalType: describeLogicalType(field.logicalTypeAnnotation),
            fields: field.primitive ? [] : field.asGroupType().fields.collect { Type child -> describeField(child) }
        ] as Map<String, Object>
        if (field.primitive && field.asPrimitiveType().primitiveTypeName.name() == 'FIXED_LEN_BYTE_ARRAY') {
            result.put('typeLength', field.asPrimitiveType().typeLength)
        }
        result
    }

    private static Map<String, Object> describeLogicalType(LogicalTypeAnnotation logical) {
        if (logical == null) return null
        // The annotation's stable token is the portion before its optional parameters.
        Map<String, Object> result = [type: logical.toString().split('\\(')[0]] as Map<String, Object>
        if (logical instanceof DecimalLogicalTypeAnnotation) {
            result.put('precision', logical.precision)
            result.put('scale', logical.scale)
        }
        else if (logical instanceof TimestampLogicalTypeAnnotation) {
            result.put('unit', logical.unit.name())
            result.put('adjustedToUTC', logical.isAdjustedToUTC())
        }
        else if (logical instanceof TimeLogicalTypeAnnotation) {
            result.put('unit', logical.unit.name())
            result.put('adjustedToUTC', logical.isAdjustedToUTC())
        }
        else if (logical instanceof IntLogicalTypeAnnotation) {
            result.put('bitWidth', logical.bitWidth)
            result.put('signed', logical.isSigned())
        }
        result
    }

    private void extractFields(Type type, String currentPath, Map<String, Class<?>> result) {
        String fieldName = currentPath.isEmpty() ? type.name : "${currentPath}.${type.name}"

        if (type.isPrimitive()) {
            PrimitiveType prim = type.asPrimitiveType()
            result[fieldName] = getJavaClass(prim)
        } else {
            GroupType group = type.asGroupType()
            group.fields.each { childType ->
                extractFields(childType, fieldName, result)
            }
        }
    }

    private Class<?> getJavaClass(PrimitiveType prim) {
        def originalType = prim.originalType

        switch (prim.primitiveTypeName) {
            case PrimitiveType.PrimitiveTypeName.BOOLEAN:
                return Boolean.class
            case PrimitiveType.PrimitiveTypeName.INT32:
                return Integer.class
            case PrimitiveType.PrimitiveTypeName.INT64:
                return Long.class
            case PrimitiveType.PrimitiveTypeName.FLOAT:
                return Float.class
            case PrimitiveType.PrimitiveTypeName.DOUBLE:
                return Double.class
            case PrimitiveType.PrimitiveTypeName.BINARY:
            case PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY:
                if (originalType == OriginalType.UTF8) {
                    return String.class
                }
                return byte[].class
            default:
                return Object.class
        }
    }
}
