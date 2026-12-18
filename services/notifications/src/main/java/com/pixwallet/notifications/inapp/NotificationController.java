package com.pixwallet.notifications.inapp;

import com.pixwallet.notifications.ApiException;
import com.pixwallet.notifications.inapp.NotificationRepository.Notification;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
class NotificationController {

    private final NotificationRepository repo;

    NotificationController(NotificationRepository repo) {
        this.repo = repo;
    }

    @GetMapping("/accounts/{id}/notifications")
    List<Notification> list(@PathVariable UUID id, @RequestParam(defaultValue = "20") int limit) {
        if (limit < 1 || limit > 50) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "limit must be between 1 and 50");
        }
        return repo.list(id, limit);
    }
}
