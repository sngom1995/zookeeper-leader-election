package sn.intouch.gu;

import org.apache.zookeeper.*;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

public class LeaderElection  implements Watcher {
    private static final String ZOOKEEPER_HOST = "localhost:2181";
    private static final int SESSION_TIMEOUT= 3000;
    public static final String ELECTION_NAMESPACE = "/election";
    private String currentZnodeName;
    private ZooKeeper zk;


    public static void main(String[] args) throws IOException, InterruptedException, KeeperException {
        LeaderElection leaderElection = new LeaderElection();
        leaderElection.connectZookeeper();
        leaderElection.volunteerForLeadership();
        leaderElection.electLeader();
        leaderElection.run();
        leaderElection.closeZookeeper();
        System.out.println("successfully disconnected to zookeeper");
    }

    public void volunteerForLeadership() throws KeeperException, InterruptedException {
        String znodePrefix = ELECTION_NAMESPACE + "/c_";
        String znodeFullPath = zk.create(znodePrefix, new byte[]{}, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL_SEQUENTIAL);
        System.out.println("znode name" +znodeFullPath);
        this.currentZnodeName = znodeFullPath.replace(ELECTION_NAMESPACE+"/", "");
    }
    public void electLeader() throws KeeperException, InterruptedException {
        List<String> children = zk.getChildren(ELECTION_NAMESPACE, false);
        Collections.sort(children);
        String smallestChild = children.get(0);
        if (smallestChild.equals(currentZnodeName)) {
            System.out.println("I am the leader");
            return;
        }
        System.out.println("I am not the leader "+ smallestChild + " is the leader");
    }
    public void connectZookeeper() throws  IOException {
        this.zk = new ZooKeeper(ZOOKEEPER_HOST, SESSION_TIMEOUT, this);
    }

    public void closeZookeeper() throws IOException, InterruptedException {
        zk.close();
    }
    @Override
    public void process(WatchedEvent watchedEvent) {
        if (Objects.requireNonNull(watchedEvent.getType()) == Event.EventType.None) {
            if (watchedEvent.getState() == Event.KeeperState.SyncConnected) {
                System.out.println("successfully connected to zookeeper");
            }
            else {
                synchronized (zk) {
                    zk.notifyAll();
                }
            }
        }
    }

    public void run() throws IOException, InterruptedException {
        synchronized (zk){
            zk.wait();
        }
    }


}
