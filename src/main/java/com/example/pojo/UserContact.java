package com.example.pojo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.*;

@Getter
@Setter
@ToString
@AllArgsConstructor
@RequiredArgsConstructor
public class UserContact {
    private Long id;

    @JsonProperty("user_id")
    private Long userId;

    private String phone;
    private String address;

    @JsonProperty("created_at")
    private String createdAt;
}
