package readybell;

import io.quarkus.logging.LoggingFilter;
import java.util.logging.Filter;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import org.jboss.logmanager.ExtLogRecord;

/**
 * Puts the record's syslog priority into the {@code prio} MDC key as a
 * {@code <N>} prefix that systemd recognises at the start of a stdout line
 * (SyslogLevelPrefix=yes) and stores as the entry's journald PRIORITY.
 * Only has a visible effect when the console format starts with
 * {@code %X{prio}} — on bin932-home the web-service unit sets that via
 * QUARKUS_LOG_CONSOLE_FORMAT; dev/test keep Quarkus's default format.
 */
@LoggingFilter(name = "journald-priority")
public final class JournaldPriorityFilter implements Filter {

    @Override
    public boolean isLoggable(LogRecord record) {
        if (record instanceof ExtLogRecord ext) {
            ext.putMdc("prio", prefix(record.getLevel().intValue()));
        }
        return true;
    }

    private static String prefix(int level) {
        if (level >= Level.SEVERE.intValue()) {
            return "<3>"; // ERROR, FATAL
        } else if (level >= Level.WARNING.intValue()) {
            return "<4>"; // WARN
        } else if (level >= Level.INFO.intValue()) {
            return "<6>"; // INFO
        }
        return "<7>"; // DEBUG, TRACE
    }
}
