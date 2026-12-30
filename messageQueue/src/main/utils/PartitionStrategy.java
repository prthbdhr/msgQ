package main.utils;

public class PartitionStrategy {
    public static int getPartition(String key, int partitionCount) {
        // Take the remainder first: Math.abs(Integer.MIN_VALUE) is still negative.
        return Math.abs(key.hashCode() % partitionCount);
    }
}
