package com.aliyun.datahub.client.util;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Enumeration;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;

public abstract class ClientUtils {
    private static final String clientId;
    private static final String ipAddress;
    private static final AtomicInteger id = new AtomicInteger();

    static {
        ipAddress = genIpAddress();
        clientId = genClientId();
    }

    public static String getClientId() {
        return clientId;
    }

    public static String getIpAddress() {
        return ipAddress;
    }

    public static String genClientTraceId(String traceIdPrefix) {
        return traceIdPrefix + String.format("%016x", ((System.currentTimeMillis() << 16) | (id.getAndIncrement() & 0xffff)));
    }

    private static String genClientId() {
        String processId = genProcessId();
        return String.format(Locale.ENGLISH, "%s@%s-(Java-%s)", ipAddress, processId, SdkVersion.VERSION);
    }

    private static String genIpAddress() {
        String ip = null;
        Enumeration<NetworkInterface> interfaces = null;
        try {
            interfaces = NetworkInterface.getNetworkInterfaces();
        } catch (SocketException e) {
            throw new RuntimeException(e);
        }

        while (interfaces.hasMoreElements()) {
            NetworkInterface element = interfaces.nextElement();
            Enumeration<InetAddress> addresses = element.getInetAddresses();
            while (addresses.hasMoreElements()) {
                InetAddress address = addresses.nextElement();
                if (address.isLoopbackAddress()) {
                    continue;
                }
                if (address instanceof Inet4Address) {
                    ip = address.getHostAddress();
                }
            }
        }
        return ip;
    }

    private static String genProcessId() {
        String processName = java.lang.management.ManagementFactory
                .getRuntimeMXBean().getName();
        return processName.substring(0, processName.indexOf('@'));
    }

    public static String extractExceptionCode(Exception ex) {
        try {
            String name = ex.getClass().getSimpleName();
            return name.replace("Exception", "");
        } catch (Exception e) {
            return "null";
        }
    }

    // Cache keys built from credentials end up in logs, so they must never carry plaintext secrets.
    public static String genCredentialFingerprint(String... parts) {
        MessageDigest md;
        try {
            md = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        for (String part : parts) {
            md.update((byte) (part == null ? 0 : 1));
            if (part != null) {
                md.update(part.getBytes(StandardCharsets.UTF_8));
            }
        }
        byte[] digest = md.digest();
        StringBuilder sb = new StringBuilder(16);
        for (int i = 0; i < 8; i++) {
            sb.append(Integer.toHexString((digest[i] & 0xFF) | 0x100).substring(1, 3));
        }
        return sb.toString();
    }

    public static void silentSleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            // nothing
        }
    }
}
