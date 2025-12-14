package sn.intouch.gu;

import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class LeaderElection implements Watcher {
    private static final String ZOOKEEPER_HOST = "localhost:2181";
    private static final int SESSION_TIMEOUT = 3000;
    public static final String ELECTION_NAMESPACE = "/election";
    private static final String TARGET_ZNODE = "/target_znode";
    private static final Logger log = LoggerFactory.getLogger(LeaderElection.class);
    private String currentZnodeName;
    private ZooKeeper zk;


    public static void main(String[] args) throws IOException, InterruptedException, KeeperException {
        LeaderElection leaderElection = new LeaderElection();
        leaderElection.connectZookeeper();
        leaderElection.watchTargetZnode();
        leaderElection.volunteerForLeadership();
        leaderElection.reelectLeader();
        leaderElection.run();
        leaderElection.closeZookeeper();
        System.out.println("successfully disconnected to zookeeper");
    }

    public void volunteerForLeadership() throws KeeperException, InterruptedException {
        String znodePrefix = ELECTION_NAMESPACE + "/c_";
        String znodeFullPath = zk.create(znodePrefix, new byte[]{}, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL_SEQUENTIAL);
        System.out.println("znode name" + znodeFullPath);
        this.currentZnodeName = znodeFullPath.replace(ELECTION_NAMESPACE + "/", "");
    }

    public void reelectLeader() throws KeeperException, InterruptedException {
        Stat predecessorStat = null;
        String predecessorZnodeName = "/";
        while (predecessorStat == null){
            List<String> children = zk.getChildren(ELECTION_NAMESPACE, false);
            Collections.sort(children);
            String smallestChild = children.get(0);
            if (smallestChild.equals(currentZnodeName)) {
                System.out.println("I am the leader");
                return;
            } else {
                System.out.println("I am not the leader " + smallestChild + " is the leader");
                int predecessorIndex = Collections.binarySearch(children, currentZnodeName) - 1;
                predecessorZnodeName = children.get(predecessorIndex);
                predecessorStat = zk.exists("/"+predecessorZnodeName, this);
            }
        }
        System.out.println("Watching znode " + currentZnodeName);
    }

    public void connectZookeeper() throws IOException {
        this.zk = new ZooKeeper(ZOOKEEPER_HOST, SESSION_TIMEOUT, this);
    }


    public void watchTargetZnode() throws KeeperException, InterruptedException {
        Stat stat = zk.exists(TARGET_ZNODE, this);
        if (stat == null) {
            return;
        }
        byte[] data = zk.getData(TARGET_ZNODE, this, stat);
        List<String> children = zk.getChildren(TARGET_ZNODE, this);
        System.out.println("Data: " + new String(data) + " Children: " + children);

    }

    public void closeZookeeper() throws IOException, InterruptedException {
        zk.close();
    }

    @Override
    public void process(WatchedEvent watchedEvent) {
        switch (watchedEvent.getType()) {
            case None:
                if (watchedEvent.getState() == Event.KeeperState.SyncConnected) {
                    System.out.println("successfully connected to zookeeper");
                } else {
                    synchronized (zk) {
                        zk.notifyAll();
                    }
                }
                break;
            case NodeDeleted:
                try {
                    reelectLeader();
                } catch (KeeperException e) {
                    log.error(e.toString());
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                break;
            case NodeCreated:
                System.out.println(TARGET_ZNODE + " was created");
                break;
            case NodeDataChanged:
                System.out.println(TARGET_ZNODE + " changed");
                break;
            case NodeChildrenChanged:
                System.out.println(TARGET_ZNODE + " children changed");
                break;
        }
        try {
            watchTargetZnode();
        }
        catch (KeeperException e) {
            log.error("Error keeper :",e);
        }
        catch (InterruptedException e) {
            log.error("Error In :",e);
        }
    }

    public void run() throws IOException, InterruptedException {
        synchronized (zk) {
            zk.wait();
        }
    }


}
