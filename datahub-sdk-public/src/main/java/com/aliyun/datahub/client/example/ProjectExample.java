package com.aliyun.datahub.client.example;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.exception.ResourceAlreadyExistException;
import com.aliyun.datahub.client.exception.ResourceNotFoundException;
import com.aliyun.datahub.client.model.GetProjectResult;
import com.aliyun.datahub.client.model.ListProjectResult;

/**
 * Project 管理示例：创建、查询、列表、更新、删除。
 */
public class ProjectExample {
    private static final DatahubClient client = ExampleConfig.newClient();

    public static void createProject() {
        try {
            client.createProject(ExampleConfig.PROJECT, "project comment");
            System.out.println("create project successful");
        } catch (ResourceAlreadyExistException e) {
            System.out.println("project already exists");
        }
    }

    public static void getProject() {
        GetProjectResult result = client.getProject(ExampleConfig.PROJECT);
        System.out.println(result.getCreateTime() + "\t" + result.getLastModifyTime() + "\t" + result.getComment());
    }

    public static void listProject() {
        ListProjectResult result = client.listProject();
        for (String name : result.getProjectNames()) {
            System.out.println(name);
        }
    }

    public static void updateProject() {
        client.updateProject(ExampleConfig.PROJECT, "new project comment");
        System.out.println("update project successful");
    }

    public static void deleteProject() {
        try {
            // project 下存在 topic 时会删除失败，需先删除所有 topic
            client.deleteProject(ExampleConfig.PROJECT);
            System.out.println("delete project successful");
        } catch (ResourceNotFoundException e) {
            System.out.println("project not found");
        }
    }

    public static void main(String[] args) {
        createProject();
        listProject();
        getProject();
        updateProject();
//        deleteProject();
    }
}
