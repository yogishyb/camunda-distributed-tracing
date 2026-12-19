package com.yogish.camunda.starterservice.controller;


import com.yogish.camunda.starterservice.dto.StartInstanceDto;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;

@Slf4j
@RestController
public class InstanceController {


    @PostMapping(path = "/start", consumes = MediaType.MULTIPART_FORM_DATA_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<StartInstanceDto> startInstance(@ModelAttribute StartInstanceDto instanceDto){

        try {
           String data  = new String( instanceDto.getPayloadFile().getBytes());
           log.info("Data {} ", data);

        } catch (IOException e) {
            throw new RuntimeException(e);
        }

        return ResponseEntity.ok(instanceDto);
    }


}
