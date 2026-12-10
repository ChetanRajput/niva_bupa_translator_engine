package nb.guard;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;

/** Proves the guard: loopback connects work, an outside address and a DNS lookup are refused. Exit 0 = guard OK. */
public class SelfTest {
    public static void main(String[] args) throws Exception {
        int ok = 0;
        try (ServerSocket server = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
             Socket s = new Socket()) {
            s.connect(new InetSocketAddress("127.0.0.1", server.getLocalPort()), 2000);
            System.out.println("loopback connect: allowed (expected)");
            ok++;
        }
        for (String host : new String[] {"8.8.8.8", "mail.nivabupa.com"}) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress(host, 25), 2000);
                System.out.println(host + ": CONNECTED - GUARD FAILED");
            } catch (SecurityException e) {
                System.out.println(host + ": blocked (expected)");
                ok++;
            }
        }
        String own = System.getenv("COMPUTERNAME");
        if (own != null) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress(own, 25), 2000);
                System.out.println(own + ": CONNECTED - GUARD FAILED");
            } catch (SecurityException e) {
                System.out.println(own + " (this PC by name): connect blocked (expected)");
                ok++;
            } catch (java.io.IOException e) {
                System.out.println(own + ": connect not blocked by guard - GUARD FAILED");
            }
        } else {
            ok++;
        }
        System.exit(ok == 4 ? 0 : 1);
    }
}
