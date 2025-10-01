package com.example;

import java.io.IOException;
import java.util.List;

public class Main {
    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Usage: java -jar DsAssignment.jar <coordinator|participant> [args...]");
            return;
        }

        String role = args[0];

        if (role.equals("coordinator")) {
            List<String> participants = List.of(
                    "javaparticipant1:60052",
                    "javaparticipant2:60053",
                    "javaparticipant3:60054",
                    "javaparticipant4:60055",
                    "javaparticipant5:60056"
            );
            new Coordinator(participants).start("tx123");

        } else if (role.contains("participant")) {
            if (args.length != 6) {
                System.out.println("Usage: java -jar DsAssignment.jar participant <nodeId> <port> <voteCommit> <pythonHost> <pythonPort>");
                return;
            }
            String nodeId = args[1];
            int port = Integer.parseInt(args[2]);
            boolean voteCommit = Boolean.parseBoolean(args[3]);
            String pythonHost = args[4];
            int pythonPort = Integer.parseInt(args[5]);

            Participant.startServer(nodeId, port, voteCommit, pythonHost, pythonPort);

        } else {
            System.out.println("Unknown role: " + role);
        }
    }
}
