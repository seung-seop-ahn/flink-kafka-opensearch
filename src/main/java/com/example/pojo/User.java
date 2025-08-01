package com.example.pojo;

import com.example.opensearch.OpenSearchKey;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.*;

@Getter
@Setter
@ToString
@AllArgsConstructor
@RequiredArgsConstructor
public class User {
    @OpenSearchKey
    private Long id;
    private String name;
    private String email;

    @JsonProperty("created_at")
    private String createdAt;
}
