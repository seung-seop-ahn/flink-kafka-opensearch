package com.example;

import com.example.pojo.JoinedUser;
import com.example.pojo.User;
import com.example.pojo.UserContact;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

public class FlinkJoinFunction extends KeyedCoProcessFunction<String, User, UserContact, JoinedUser> {

    private transient ValueState<User> userState;
    private transient ValueState<UserContact> userContactValueState;

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<User> userDescriptor = new ValueStateDescriptor<>("userState", TypeInformation.of(User.class));
        ValueStateDescriptor<UserContact> contactDescriptor = new ValueStateDescriptor<>("userContactValueState", TypeInformation.of(UserContact.class));

        userState = getRuntimeContext().getState(userDescriptor);
        userContactValueState = getRuntimeContext().getState(contactDescriptor);
    }

    @Override
    public void processElement1(User user, Context ctx, Collector<JoinedUser> out) throws Exception {
        userState.update(user);

        UserContact userContact = userContactValueState.value();

        if (userContact != null) {
            out.collect(new JoinedUser(user, userContact));
        }
    }

    @Override
    public void processElement2(UserContact userContact, Context ctx, Collector<JoinedUser> out) throws Exception {
        userContactValueState.update(userContact);

        User user = userState.value();

        if (user != null) {
            out.collect(new JoinedUser(user, userContact));
        }
    }
}