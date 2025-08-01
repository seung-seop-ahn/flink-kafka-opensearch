package com.example.pojo;

import com.example.opensearch.OpenSearchKey;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

@Getter
@Setter
@ToString
@AllArgsConstructor
public class JoinedUser {
    @OpenSearchKey
    String id;
    String name;
    String email;
    String phone;
    String address;

    public JoinedUser(User user, UserContact contact) {
        this.id = user.getId().toString();
        this.name = user.getName();
        this.email = user.getEmail();
        this.phone = contact.getPhone();
        this.address = contact.getAddress();
    }
}
