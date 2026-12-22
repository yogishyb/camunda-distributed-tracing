package com.yogish.camunda.flowmanager;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.flowmanager.designer.DesignController;
import com.yogish.camunda.flowmanager.deploy.ReleaseController;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.jupiter.api.Assertions.*;

class DesignReleaseIntegrationTest {
    @Test void releasePinsImmutableRevisionAndReviewIsSingleTransition() throws Exception {
        try(var pg=EmbeddedPostgres.builder().setServerConfig("unix_socket_directories","").start();
            var context=new SpringApplicationBuilder(FlowManagerApplication.class).run(
                    "--server.port=0","--spring.datasource.url="+pg.getJdbcUrl("postgres","postgres"),
                    "--spring.datasource.username=postgres","--spring.datasource.password=")) {
            var drafts=context.getBean(DesignController.class);
            var releases=context.getBean(ReleaseController.class);
            var mapper=new ObjectMapper();
            var original=mapper.readTree("{\"topic\":\"payments\"}");
            var changed=mapper.readTree("{\"topic\":\"claims\"}");
            var first=drafts.create(new DesignController.Create(DesignController.Kind.CONNECTION,"intake",original));
            var release=releases.submit(new ReleaseController.Submit("release-1","local",
                    List.of(new ReleaseController.Item(first.artifactId(),first.revision()))));
            assertEquals("PENDING_REVIEW",release.status());
            var second=drafts.append(first.artifactId(),new DesignController.Update(1,changed));
            assertEquals(2,second.revision());
            assertEquals(original,mapper.readTree(drafts.revision(first.artifactId(),1).content()));
            assertEquals(changed,mapper.readTree(drafts.revision(first.artifactId(),2).content()));
            assertThrows(ResponseStatusException.class,()->drafts.append(first.artifactId(),new DesignController.Update(1,original)));
            assertThrows(ResponseStatusException.class,()->releases.submit(new ReleaseController.Submit("bad","local",
                    List.of(new ReleaseController.Item(first.artifactId(),9)))));
            var approved=releases.review(release.id(),new ReleaseController.Review(ReleaseController.Decision.APPROVE,"Checked manifest"));
            assertEquals("APPROVED",approved.status());
            assertEquals(1,approved.items().getFirst().revision());
            assertEquals("Checked manifest",approved.reviewReason());
            assertNotNull(approved.reviewedAt());
            assertThrows(ResponseStatusException.class,()->releases.review(release.id(),new ReleaseController.Review(ReleaseController.Decision.REJECT,"Late")));
            var rejected=releases.submit(new ReleaseController.Submit("release-2","local",List.of(new ReleaseController.Item(first.artifactId(),2))));
            assertEquals("REJECTED",releases.review(rejected.id(),new ReleaseController.Review(ReleaseController.Decision.REJECT,"Needs work")).status());
            assertEquals(0,context.getBean(JdbcTemplate.class).queryForObject(
                    "select count(*) from information_schema.tables where table_name='inbound_profile'",Integer.class));
        }
    }
}
