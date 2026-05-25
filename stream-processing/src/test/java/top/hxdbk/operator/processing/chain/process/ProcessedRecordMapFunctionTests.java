package top.hxdbk.operator.processing.chain.process;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.apache.flink.api.common.functions.OpenContext;
import top.hxdbk.operator.processing.chain.ProcessedRecord;

class ProcessedRecordMapFunctionTests {

    @Test
    void shouldAssignSnowflakeIdWhenMappingPayload() throws Exception {
        ProcessedRecordMapFunction function = new ProcessedRecordMapFunction(65535, 1, 1);
        function.open((OpenContext) null);

        ProcessedRecord first = function.map(" first ");
        ProcessedRecord second = function.map("second");

        Assertions.assertTrue(first.id() > 0);
        Assertions.assertTrue(second.id() > first.id());
        Assertions.assertEquals("first", first.payload());
        Assertions.assertEquals("kafka", first.source());
    }

    @Test
    void shouldTruncatePayloadAfterGeneratingId() throws Exception {
        ProcessedRecordMapFunction function = new ProcessedRecordMapFunction(4, 1, 1);
        function.open((OpenContext) null);

        ProcessedRecord record = function.map(" 123456 ");

        Assertions.assertTrue(record.id() > 0);
        Assertions.assertEquals("1234", record.payload());
    }
}
