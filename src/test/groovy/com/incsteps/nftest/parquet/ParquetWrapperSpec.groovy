package com.incsteps.nftest.parquet

import groovy.json.JsonOutput
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest

class ParquetWrapperSpec extends Specification {
    @TempDir Path directory
    private final List<Fixtures.Row> sample = [
        new Fixtures.Row('first', 1.25d, true),
        new Fixtures.Row('second', null, null),
    ]

    def 'upstream positional APIs and new named access work on the same table'() {
        given:
        def table = PathExtension.getParquet(write('results: labels.parquet', sample))

        expect:
        table.columnCount() == 3
        table.columnNames.toList() == ['id', 'score', 'called']
        table.schema == [id: String, score: Double, called: Boolean]
        table.rowCount == 2L
        table.rows*.toList() == [['first', 1.25d, true], ['second', null, null]]
        table.rowIndex(0).toList() == table.rowIndex(1).toList()
        table.rowIndex(2).toList() == ['second', null, null]
        table.rowMaps[1] == [id: 'second', score: null, called: null]
        table.read(Fixtures.Projection)[0] == new Fixtures.Projection('first', 1.25d)
    }

    def 'readers retain schema, nullability, and compression details for assertions'() {
        given:
        def file = directory.resolve('nested.parquet')
        Fixtures.write(file, Fixtures.NestedRow,
                [new Fixtures.NestedRow('first', new Fixtures.Details(7, null), ['a'])],
                CompressionCodecName.SNAPPY, 'first')
        def table = PathExtension.getParquet(file)
        def field = table.schemaDetails.fields.find { it.name == 'details' }

        expect:
        field.fields*.name == ['count', 'description']
        field.fields[0].physicalType == 'INT32'
        field.fields[0].nullable == false
        field.fields[1].logicalType == [type: 'STRING']
        field.fields[1].nullable == true
        table.rowMaps[0].details == [count: 7, description: null]
        table.rowGroupCount == 1
        table.rowGroups[0].rowCount == 1L
        table.rowGroups[0].columns.find { it.path == ['details', 'count'] }.codec == 'SNAPPY'
        table.compressionCodecs == ['SNAPPY']
    }

    def 'snapshots match the pipeline digests across different writer metadata'() {
        given:
        def firstPath = write('first/results.parquet', sample, 'first')
        def secondPath = write('second/results.parquet', sample, 'second')
        def first = PathExtension.getParquet(firstPath)
        def second = PathExtension.getParquet(secondPath)
        def orderedRows = [['first', 1.25d, true], ['second', null, null]]

        expect:
        Files.mismatch(firstPath, secondPath) >= 0L
        first.snapshot() == second.snapshot()
        first.snapshot(compact: true) == second.snapshot(compact: true)
        first.snapshot() == [
            file: 'results.parquet', schema: first.schemaDetails, codecs: ['SNAPPY'],
            rows_sha256: checksum(orderedRows),
        ]
        first.snapshot(compact: true) == [
            file: 'results.parquet', codecs: ['SNAPPY'],
            schema_and_rows_sha256: checksum([first.schemaDetails, orderedRows]),
        ]
    }

    def 'digests detect value and row-order changes and distinguish null from non-finite numbers'() {
        given:
        def baseline = PathExtension.getParquet(write('baseline.parquet', sample))
        def swapped = PathExtension.getParquet(write('swapped.parquet', sample.reverse()))
        def changed = PathExtension.getParquet(write('changed.parquet', [
            sample[0], new Fixtures.Row('second', Double.NaN, null),
        ]))
        def infinite = PathExtension.getParquet(write('infinite.parquet', [
            sample[0], new Fixtures.Row('second', Double.POSITIVE_INFINITY, null),
        ]))

        expect:
        baseline.snapshot().rows_sha256 != swapped.snapshot().rows_sha256
        baseline.snapshot().rows_sha256 != changed.snapshot().rows_sha256
        Double.isNaN(changed.rowMaps[1].score)
        changed.snapshot().rows_sha256 != infinite.snapshot().rows_sha256
    }

    def 'empty files still expose their columns and schema in snapshots'() {
        given:
        def table = PathExtension.getParquet(write('empty.parquet', []))
        def baseline = PathExtension.getParquet(write('baseline.parquet', sample))

        expect:
        table.rowCount == 0L
        table.rows.empty
        table.rowMaps.empty
        table.rowGroups.empty
        table.compressionCodecs.empty
        table.columnNames.toList() == baseline.columnNames.toList()
        table.snapshot().schema == baseline.snapshot().schema
        table.snapshot().rows_sha256 == checksum([])
    }

    private Path write(String name, List<Fixtures.Row> rows, String writer = 'fixture') {
        Path file = directory.resolve(name)
        Files.createDirectories(file.parent)
        Fixtures.write(file, Fixtures.Row, rows, CompressionCodecName.SNAPPY, writer)
        file
    }

    private static String checksum(Object value) {
        MessageDigest.getInstance('SHA-256')
                .digest(JsonOutput.toJson(value).getBytes(StandardCharsets.UTF_8))
                .encodeHex().toString()
    }
}
