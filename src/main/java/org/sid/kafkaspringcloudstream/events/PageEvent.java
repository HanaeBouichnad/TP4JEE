package org.sid.kafkaspringcloudstream.events;

import java.util.Date;

//MESSAGE=PageEvent
public record PageEvent(String name, String user, Date date,long duration) {
}
