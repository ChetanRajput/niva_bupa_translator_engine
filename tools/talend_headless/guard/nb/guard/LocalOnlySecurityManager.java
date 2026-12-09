package nb.guard;

import java.io.FileWriter;
import java.net.SocketPermission;
import java.security.Permission;

/**
 * JVM-wide network guard for running built Talend jobs locally: any socket connect, listen or DNS lookup that
 * is not loopback is refused (SecurityException) and logged. Everything else is allowed.
 *
 * Use: java -Djava.security.manager=nb.guard.LocalOnlySecurityManager -cp guard.jar;... <job main>
 * Blocked attempts go to stderr and to the file in -Dnb.guard.log (if set).
 */
public class LocalOnlySecurityManager extends SecurityManager {

    private static final String OWN_NAME = String.valueOf(System.getenv("COMPUTERNAME"));

    @Override
    public void checkPermission(Permission perm) {
        if (perm instanceof SocketPermission) {
            check((SocketPermission) perm);
        }
    }

    @Override
    public void checkPermission(Permission perm, Object context) {
        checkPermission(perm);
    }

    private static void check(SocketPermission p) {
        String name = p.getName();                       // host[:port]
        String host = name.startsWith("[") ? name.substring(1, name.indexOf(']')) : name.split(":")[0];
        if (isLoopback(host)) {
            return;
        }
        // JavaMail looks up this PC's own name for the SMTP greeting: allow that lookup, never a connection to it
        if ("resolve".equals(p.getActions()) && host.equalsIgnoreCase(OWN_NAME)) {
            return;
        }
        String msg = "nb.guard BLOCKED " + p.getActions() + " " + name;
        System.err.println(msg);
        String log = System.getProperty("nb.guard.log");
        if (log != null) {
            try (FileWriter w = new FileWriter(log, true)) {
                w.write(msg + System.lineSeparator());
            } catch (Exception ignored) {
                // the block itself must not depend on logging
            }
        }
        throw new SecurityException(msg);
    }

    private static boolean isLoopback(String host) {
        return host.equals("localhost") || host.startsWith("127.") || host.equals("::1")
                || host.equals("0:0:0:0:0:0:0:1") || host.isEmpty();   // empty = bind on a local port
    }
}
