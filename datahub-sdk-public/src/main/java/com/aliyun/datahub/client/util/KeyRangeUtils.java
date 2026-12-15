package com.aliyun.datahub.client.util;


import java.math.BigInteger;
import java.security.MessageDigest;
import java.util.Map;
import java.util.TreeMap;

public abstract class KeyRangeUtils {
    public static String trivialSplit(String beginKey, String endKey) throws Exception {
        return bigIntToHash(
                    hashKeyToBigInt(beginKey).add(hashKeyToBigInt(endKey)).divide(new BigInteger("2")));
    }

    private static BigInteger hashKeyToBigInt(String hashKey) throws Exception {
        if (hashKey.length() != 32) {
            throw new Exception("Invalid Hash Key Range.");
        }
        return new BigInteger(hashKey, 16);
    }

    private static String bigIntToHash(BigInteger keyValue) throws Exception {
        String hashKey = keyValue.toString(16);
        if (hashKey.length() > 32) {
            throw new Exception("Invalid value.");
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 32 - hashKey.length(); ++i) {
            sb.append("0");
        }
        sb.append(hashKey);
        return sb.toString().toUpperCase();
    }

    public static String genShardIdByPartitionKey(String partitionKey, Map<String, String> hashKeyMap) {
        return genShardIdByHashKey(genMd5(partitionKey), hashKeyMap);
    }

    // hashKeyMap: <shardId, beginKey>
    public static String genShardIdByHashKey(String hashKey, Map<String, String> hashKeyMap) {
        if (!checkHashKeyValid(hashKey)) {
            return null;
        }

        String maxHashKey = null;
        String maxShardId = null;
        hashKey = hashKey.toUpperCase();
        for (Map.Entry<String, String> entry : hashKeyMap.entrySet()) {
            String shardId = entry.getKey();
            String pivot = entry.getValue().toUpperCase();

            if (hashKey.compareTo(pivot) >= 0 && (maxHashKey == null || maxHashKey.compareTo(pivot) < 0)) {
                maxHashKey = pivot;
                maxShardId = shardId;
            }
        }
        return maxShardId;
    }

    public static String genShardIdByPartitionKey(String partitionKey, TreeMap<String, String> hashKeyMap) {
        return genShardIdByHashKey(genMd5(partitionKey), hashKeyMap);
    }

    // hashKeyMap: <beginKey, shardId>
    public static String genShardIdByHashKey(String hashKey, TreeMap<String, String> hashKeyMap) {
        if (!checkHashKeyValid(hashKey)) {
            return null;
        }

        Map.Entry<String, String> entry = hashKeyMap.floorEntry(hashKey.toUpperCase());
        return entry != null ? entry.getValue() : null;
    }

    private static boolean checkHashKeyValid(String hashKey) {
        if (hashKey == null) {
            return false;
        }

        hashKey = hashKey.toUpperCase();
        if (hashKey.length() != 32) {
            return false;
        }

        for (int i = 0; i < hashKey.length(); ++i) {
            char c = hashKey.charAt(i);
            if ((c < '0' || c > '9') && (c < 'A' || c > 'F')) {
                return false;
            }
        }
        return true;
    }

    public static String genMd5(String partitionKey) {
        if (partitionKey == null) {
            return null;
        }
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] array = md.digest(partitionKey.getBytes());
            StringBuilder sb = new StringBuilder();
            for (byte b : array) {
                sb.append(Integer.toHexString((b & 0xFF) | 0x100).substring(1, 3));
            }
            return sb.toString();
        } catch (Exception e) {
            //
        }
        return null;

    }
}
