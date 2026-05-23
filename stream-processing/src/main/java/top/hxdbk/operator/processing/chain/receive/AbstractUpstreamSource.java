package top.hxdbk.operator.processing.chain.receive;

import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Defines abstract upstream source behavior for inbound data.
 */
public abstract class AbstractUpstreamSource {

    public abstract DataStreamSource<String> receive(StreamExecutionEnvironment environment);
}
