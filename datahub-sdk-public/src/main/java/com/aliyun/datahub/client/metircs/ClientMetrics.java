package com.aliyun.datahub.client.metircs;

import com.codahale.metrics.*;
import com.codahale.metrics.json.MetricsModule;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public abstract class ClientMetrics {
    private static final MetricProxy proxy = new MetricProxy();

    public static void registerMetrics(List<String> types) {
        proxy.registerMetrics(types);
    }

    public static void startMetrics() {
        List<String> types = new ArrayList<>();
        for (MetricType type : MetricType.class.getEnumConstants()) {
            types.add(type.getName());
        }
        registerMetrics(types);
        proxy.start(true, 60);
    }

    public static String getJsonResult() {
        return proxy.getJsonResult();
    }

    public static void stopMetrics() {
        proxy.stop();
    }

    public static MetricProxy getMetricProxy() {
        return proxy;
    }

    public static String genMetricKey(String project, String topic) {
        return genMetricKey(project, topic, null);
    }

    public static String genMetricKey(String project, String topic, String subId) {
        StringBuilder sb = new StringBuilder(project);
        sb.append(".").append(topic);
        if (subId != null) {
            sb.append(".").append(subId);
        }
        return sb.toString();
    }

    public static class MetricProxy {
        private final Set<String> typeSet = new HashSet<>();
        private final MetricRegistry metrics = new MetricRegistry();
        private Slf4jReporter slf4jReporter;
        private ObjectMapper mapper;

        public void start(boolean enableLogReporter, int intervalSeconds) {
            mapper = new ObjectMapper().registerModule(new MetricsModule(
                    TimeUnit.SECONDS, TimeUnit.MICROSECONDS, false));
            if (enableLogReporter) {
                this.slf4jReporter = Slf4jReporter.forRegistry(metrics)
                .outputTo(LoggerFactory.getLogger("com.aliyun.datahub.client.metrics"))
                .prefixedWith("Metric")
                .convertDurationsTo(TimeUnit.MICROSECONDS)
                .convertRatesTo(TimeUnit.SECONDS)
                .withLoggingLevel(Slf4jReporter.LoggingLevel.INFO)
                .build();
                this.slf4jReporter.start(intervalSeconds, TimeUnit.SECONDS);
            }
        }

        public void stop() {
            if (slf4jReporter != null) {
                slf4jReporter.stop();
            }
        }

        public String getJsonResult() {
            try {
                return mapper.writeValueAsString(metrics);
            } catch (Exception e) {
                return null;
            }
        }

        public Meter getMeter(String type, String key) {
            if (!typeSet.contains(type)) {
                return null;
            }
            String name = key + "." + type;
            return metrics.meter(name);
        }

        public Timer getTimer(String type, String key) {
            if (!typeSet.contains(type)) {
                return null;
            }
            String name = key + "." + type;
            return metrics.timer(name);
        }

        public Timer.Context getTimerContext(String type, String key) {
            Timer timer = getTimer(type, key);
            return timer != null ? timer.time() : null;
        }

        public Counter getCounter(String type, String key) {
            if (!typeSet.contains(type)) {
                return null;
            }
            String name = key + "." + type;
            return metrics.counter(name);
        }

        public Histogram getHistogram(String type, String key) {
            if (!typeSet.contains(type)) {
                return null;
            }
            String name = key + "." + type;
            return metrics.histogram(name);
        }

        public void registerMetrics(List<String> types) {
            typeSet.addAll(types);
        }
    }
}
