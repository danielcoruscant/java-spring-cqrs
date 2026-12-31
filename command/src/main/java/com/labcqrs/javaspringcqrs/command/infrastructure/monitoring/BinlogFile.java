package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

import java.util.List;

/** Arquivo na ordem devolvida por SHOW BINARY LOGS. A posição é relativa ao arquivo de origem. */
record BinlogFile(String name, long size) {
    static long backlog(List<BinlogFile> files, String file, long position) {
        long remaining = -1;
        for (var entry : files) {
            if (entry.name.equals(file)) {
                if (position < 0 || position > entry.size) {
                    return -1;
                }
                remaining = entry.size - position;
            } else if (remaining >= 0) {
                remaining += entry.size;
            }
        }
        return remaining;
    }
}
