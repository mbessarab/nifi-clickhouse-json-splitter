package com.example.nifi.clickhouse;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Потоковое экранирование UTF-8-байтов как значение JSON string (кавычки, обратный слэш и символы управления согласно правилам JSON).
 * Используется при упаковке {@code data_content} и прочих строковых полей в JSONEachRow.
 */
final class JsonStringEscapingOutputStream extends OutputStream {
    private static final byte[] HEX = "0123456789abcdef".getBytes(StandardCharsets.US_ASCII);

    private final OutputStream delegate;

    JsonStringEscapingOutputStream(final OutputStream delegate) {
        this.delegate = delegate;
    }

    @Override
    public void write(final int value) throws IOException {
        final int b = value & 0xff;
        switch (b) {
            case '"':
                delegate.write('\\');
                delegate.write('"');
                break;
            case '\\':
                delegate.write('\\');
                delegate.write('\\');
                break;
            case '\b':
                delegate.write('\\');
                delegate.write('b');
                break;
            case '\f':
                delegate.write('\\');
                delegate.write('f');
                break;
            case '\n':
                delegate.write('\\');
                delegate.write('n');
                break;
            case '\r':
                delegate.write('\\');
                delegate.write('r');
                break;
            case '\t':
                delegate.write('\\');
                delegate.write('t');
                break;
            default:
                if (b < 0x20) {
                    delegate.write('\\');
                    delegate.write('u');
                    delegate.write('0');
                    delegate.write('0');
                    delegate.write(HEX[(b >> 4) & 0x0f]);
                    delegate.write(HEX[b & 0x0f]);
                } else {
                    delegate.write(b);
                }
        }
    }

    @Override
    public void write(final byte[] b, final int off, final int len) throws IOException {
        for (int i = off; i < off + len; i++) {
            write(b[i]);
        }
    }

    @Override
    public void flush() throws IOException {
        delegate.flush();
    }
}
