package io.github.inbox.order.admin;

import io.github.inbox.order.events.EventReplayer;
import io.github.inbox.order.events.ReplayedEvent;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/v1/admin/event-replays")
public class EventReplayController {

    private final EventReplayer replayer;

    public EventReplayController(EventReplayer replayer) {
        this.replayer = replayer;
    }

    @PostMapping
    public List<ReplayedEvent> replay(@RequestBody @Valid EventReplayRequest request) {
        return replayer.replay(request.eventIds());
    }
}
